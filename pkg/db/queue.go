package db

import (
	"database/sql"
	"time"

	"dp2strm/pkg/models"
)

// EnqueueTask adds or updates a task in the persistent sync_queue.
// Higher priorities upgrade existing tasks; completed tasks reset to pending.
func (d *DB) EnqueueTask(itemType string, itemID int, action string, priority int) error {
	now := formatDBTime(time.Now())
	query := `
	INSERT INTO sync_queue (item_type, item_id, action, priority, status, attempts, created_at, updated_at)
	VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)
	ON CONFLICT(item_type, item_id, action) DO UPDATE SET
		priority = CASE WHEN EXCLUDED.priority > sync_queue.priority THEN EXCLUDED.priority ELSE sync_queue.priority END,
		status = CASE WHEN sync_queue.status IN ('completed', 'failed') THEN 'pending' ELSE sync_queue.status END,
		updated_at = EXCLUDED.updated_at;
	`
	_, err := d.conn.Exec(query, itemType, itemID, action, priority, now, now)
	return err
}

// PopNextTask atomically retrieves and marks in_progress the next pending task.
// High-priority tasks (>= PriorityReconcile) execute before normal round-robin ordering.
func (d *DB) PopNextTask(preferredType string) (*models.QueueItem, error) {
	nowTime := time.Now().UTC()
	now := formatDBTime(nowTime)

	// 1. High-priority tasks first (VIP, Reconcile, etc.)
	item, err := d.scanQueueRow(d.conn.QueryRow(`
		SELECT id, item_type, item_id, action, priority, status, attempts, last_error, created_at, updated_at
		FROM sync_queue
		WHERE status = 'pending' AND priority >= ?
		ORDER BY priority DESC, id ASC
		LIMIT 1
	`, models.PriorityReconcile))
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}

	// 2. Round-robin by preferredType among highest remaining priority tier
	if item == nil && preferredType != "" {
		item, err = d.scanQueueRow(d.conn.QueryRow(`
			SELECT id, item_type, item_id, action, priority, status, attempts, last_error, created_at, updated_at
			FROM sync_queue
			WHERE status = 'pending'
			  AND priority = (SELECT MAX(priority) FROM sync_queue WHERE status = 'pending')
			  AND item_type = ?
			ORDER BY id ASC
			LIMIT 1
		`, preferredType))
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
	}

	// 3. Fallback to any pending task
	if item == nil {
		item, err = d.scanQueueRow(d.conn.QueryRow(`
			SELECT id, item_type, item_id, action, priority, status, attempts, last_error, created_at, updated_at
			FROM sync_queue
			WHERE status = 'pending'
			ORDER BY priority DESC, id ASC
			LIMIT 1
		`))
		if err != nil {
			if err == sql.ErrNoRows {
				return nil, nil
			}
			return nil, err
		}
	}

	if item == nil {
		return nil, nil
	}

	res, uErr := d.conn.Exec(`UPDATE sync_queue SET status = 'in_progress', updated_at = ? WHERE id = ? AND status = 'pending'`, now, item.ID)
	if uErr != nil {
		return nil, uErr
	}
	if ra, _ := res.RowsAffected(); ra == 0 {
		return d.PopNextTask(preferredType)
	}

	item.Status = "in_progress"
	item.UpdatedAt = nowTime
	return item, nil
}

func (d *DB) scanQueueRow(row *sql.Row) (*models.QueueItem, error) {
	var item models.QueueItem
	var lastErr sql.NullString
	err := row.Scan(
		&item.ID, &item.ItemType, &item.ItemID, &item.Action, &item.Priority,
		&item.Status, &item.Attempts, &lastErr, &item.CreatedAt, &item.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	if lastErr.Valid {
		item.LastError = lastErr.String
	}
	return &item, nil
}

func (d *DB) MarkTaskComplete(taskID int) error {
	_, err := d.conn.Exec(`DELETE FROM sync_queue WHERE id = ?`, taskID)
	return err
}

// MarkTasksComplete removes a slice of completed queue task IDs in a single transaction.
func (d *DB) MarkTasksComplete(taskIDs []int) error {
	if len(taskIDs) == 0 {
		return nil
	}
	tx, err := d.conn.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`DELETE FROM sync_queue WHERE id = ?`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, id := range taskIDs {
		if _, err := stmt.Exec(id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (d *DB) MarkTaskFailed(taskID int, errMsg string) error {
	_, err := d.conn.Exec(`UPDATE sync_queue SET status = 'failed', attempts = attempts + 1, last_error = ?, updated_at = ? WHERE id = ?`, errMsg, formatDBTime(time.Now()), taskID)
	return err
}

func (d *DB) RequeueTask(taskID int) error {
	_, err := d.conn.Exec(`UPDATE sync_queue SET status = 'pending', updated_at = ? WHERE id = ?`, formatDBTime(time.Now()), taskID)
	return err
}

func (d *DB) ResetInProgressTasks() error {
	_, err := d.conn.Exec(`UPDATE sync_queue SET status = 'pending', updated_at = ? WHERE status = 'in_progress'`, formatDBTime(time.Now()))
	return err
}

func (d *DB) GetQueuedItemIDsMap(itemType string) (map[int]bool, error) {
	rows, err := d.conn.Query(`SELECT item_id FROM sync_queue WHERE item_type = ? AND status IN ('pending', 'in_progress')`, itemType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := make(map[int]bool)
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err == nil {
			res[id] = true
		}
	}
	return res, rows.Err()
}

// DeduplicateQueue removes redundant write tasks when a higher-level reconcile task is already pending.
func (d *DB) DeduplicateQueue() (int64, error) {
	res, err := d.conn.Exec(`
		DELETE FROM sync_queue
		WHERE status = 'pending' AND action IN ('write_movie', 'write_series_shell')
		  AND EXISTS (
			  SELECT 1 FROM sync_queue sq2
			  WHERE sq2.item_type = sync_queue.item_type
			    AND sq2.item_id = sync_queue.item_id
			    AND sq2.action IN ('reconcile_movie', 'reconcile_series')
		  );
	`)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// QueueStats summarizes queue counts broken down by media type and action.
type QueueStats struct {
	Pending           int
	InProgress        int
	Failed            int
	MovieAdds         int
	MovieReconciles   int
	MovieDeletes      int
	SeriesAdds        int
	SeriesUpdates     int
	SeriesReconciles  int
	SeriesActivations int
	SeriesDeletes     int
}

func (q QueueStats) TotalMovies() int {
	return q.MovieAdds + q.MovieReconciles + q.MovieDeletes
}

func (q QueueStats) TotalSeries() int {
	return q.SeriesAdds + q.SeriesUpdates + q.SeriesReconciles + q.SeriesActivations + q.SeriesDeletes
}

func (d *DB) GetQueueStats() (pending, inProgress, failed int, err error) {
	stats, err := d.GetDetailedQueueStats()
	if err != nil {
		return 0, 0, 0, err
	}
	return stats.Pending, stats.InProgress, stats.Failed, nil
}

func (d *DB) GetDetailedQueueStats() (QueueStats, error) {
	query := `
	SELECT
		SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status = 'in_progress' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'movie' AND action = 'write_movie' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'movie' AND action LIKE 'reconcile%' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'movie' AND action = 'delete' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'series' AND action = 'write_series_shell' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'series' AND action = 'update_episodes' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'series' AND action LIKE 'reconcile%' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'series' AND action = 'activate' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END),
		SUM(CASE WHEN item_type = 'series' AND action = 'delete' AND status IN ('pending', 'in_progress') THEN 1 ELSE 0 END)
	FROM sync_queue
	`
	var p, ip, f sql.NullInt64
	var mAdds, mRec, mDel sql.NullInt64
	var sAdds, sUpd, sRec, sAct, sDel sql.NullInt64
	err := d.conn.QueryRow(query).Scan(&p, &ip, &f, &mAdds, &mRec, &mDel, &sAdds, &sUpd, &sRec, &sAct, &sDel)
	if err != nil {
		return QueueStats{}, err
	}
	return QueueStats{
		Pending:           int(p.Int64),
		InProgress:        int(ip.Int64),
		Failed:            int(f.Int64),
		MovieAdds:         int(mAdds.Int64),
		MovieReconciles:   int(mRec.Int64),
		MovieDeletes:      int(mDel.Int64),
		SeriesAdds:        int(sAdds.Int64),
		SeriesUpdates:     int(sUpd.Int64),
		SeriesReconciles:  int(sRec.Int64),
		SeriesActivations: int(sAct.Int64),
		SeriesDeletes:     int(sDel.Int64),
	}, nil
}

func (d *DB) GetRecentQueueTasks(limit int, statusFilter string) ([]models.QueueItem, error) {
	if limit <= 0 {
		limit = 50
	}
	var query string
	var rows *sql.Rows
	var err error
	if statusFilter != "" {
		query = `SELECT id, item_type, item_id, action, priority, status, attempts, last_error, created_at, updated_at FROM sync_queue WHERE status = ? ORDER BY updated_at DESC LIMIT ?`
		rows, err = d.conn.Query(query, statusFilter, limit)
	} else {
		query = `SELECT id, item_type, item_id, action, priority, status, attempts, last_error, created_at, updated_at FROM sync_queue ORDER BY updated_at DESC LIMIT ?`
		rows, err = d.conn.Query(query, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []models.QueueItem
	for rows.Next() {
		var item models.QueueItem
		var lastErr sql.NullString
		if err := rows.Scan(&item.ID, &item.ItemType, &item.ItemID, &item.Action, &item.Priority, &item.Status, &item.Attempts, &lastErr, &item.CreatedAt, &item.UpdatedAt); err == nil {
			if lastErr.Valid {
				item.LastError = lastErr.String
			}
			items = append(items, item)
		}
	}
	return items, rows.Err()
}
