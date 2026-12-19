package db

import (
	"database/sql"
	"time"

	"dp2strm/pkg/models"
)

// EnqueueTask adds or updates a task in the persistent sync_queue with default sort_key 0.
func (d *DB) EnqueueTask(itemType string, itemID int, action string, priority int) error {
	return d.EnqueueTaskWithSortKey(itemType, itemID, action, priority, 0)
}

// EnqueueTaskWithSortKey adds or updates a task in the persistent sync_queue with an explicit sort_key.
// Higher priorities upgrade existing tasks; completed/failed tasks reset to pending.
func (d *DB) EnqueueTaskWithSortKey(itemType string, itemID int, action string, priority int, sortKey int64) error {
	return d.EnqueueTaskWithSortKeyAndShard(itemType, itemID, action, priority, sortKey, "")
}

func enqueueTaskWith(q sqlExecer, itemType string, itemID int, action string, priority int, sortKey int64, shard string) error {
	now := formatDBTime(time.Now())
	query := `
	INSERT INTO sync_queue (item_type, item_id, action, priority, sort_key, shard, status, attempts, created_at, updated_at)
	VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)
	ON CONFLICT(item_type, item_id, action) DO UPDATE SET
		priority = CASE WHEN EXCLUDED.priority > sync_queue.priority THEN EXCLUDED.priority ELSE sync_queue.priority END,
		sort_key = EXCLUDED.sort_key,
		shard = CASE WHEN EXCLUDED.shard != '' THEN EXCLUDED.shard ELSE sync_queue.shard END,
		status = CASE WHEN sync_queue.status IN ('completed', 'failed') THEN 'pending' ELSE sync_queue.status END,
		updated_at = EXCLUDED.updated_at;
	`
	_, err := q.Exec(query, itemType, itemID, action, priority, sortKey, shard, now, now)
	return err
}

// EnqueueTaskWithSortKeyAndShard adds or updates a task in sync_queue with explicit sort_key and shard.
func (d *DB) EnqueueTaskWithSortKeyAndShard(itemType string, itemID int, action string, priority int, sortKey int64, shard string) error {
	return enqueueTaskWith(d.conn, itemType, itemID, action, priority, sortKey, shard)
}

// EnqueueTaskWithSortKeyAndShard adds or updates a queue task within the active StageTx.
func (stx *StageTx) EnqueueTaskWithSortKeyAndShard(itemType string, itemID int, action string, priority int, sortKey int64, shard string) error {
	return enqueueTaskWith(stx.tx, itemType, itemID, action, priority, sortKey, shard)
}

// PopNextTask atomically retrieves and marks in_progress the next pending task.
// VIP tasks (>= PriorityVIP) bypass round-robin; all lower priorities alternate by preferredType
// and drain in priority DESC, sort_key DESC, id ASC order.
func (d *DB) PopNextTask(preferredType string) (*models.QueueItem, error) {
	return d.PopNextTaskForBatch(preferredType, "", "", false)
}

// PopNextTaskForBatch retrieves and claims the next pending task, optionally anchored to a single
// (lockedType, lockedShard) so each batch writes only one Emby library root or shard.
func (d *DB) PopNextTaskForBatch(preferredType, lockedType, lockedShard string, shardLocked bool) (*models.QueueItem, error) {
	return d.PopNextTaskForBatchMode(preferredType, lockedType, lockedShard, shardLocked, false)
}

// PopNextTaskForBatchMode retrieves and claims the next pending task, optionally anchored to a
// single (lockedType, lockedShard). When lockedIsDrip is false, an anchored batch coalesces all
// non-VIP, non-drip actions (reconcile, update_episodes, adds, delete) within that shard; when
// lockedIsDrip is true, it drains only PriorityAutoActivate tasks within that shard while yielding
// to any higher-priority work.
func (d *DB) PopNextTaskForBatchMode(preferredType, lockedType, lockedShard string, shardLocked, lockedIsDrip bool) (*models.QueueItem, error) {
	nowTime := time.Now().UTC()
	now := formatDBTime(nowTime)

	const cols = `id, item_type, item_id, action, priority, sort_key, shard, status, attempts, last_error, created_at, updated_at`

	// 1. High-priority VIP tasks first (bypass movie/series round-robin and shard lock)
	item, err := d.scanQueueRow(d.conn.QueryRow(`
		SELECT `+cols+`
		FROM sync_queue
		WHERE status = 'pending' AND priority >= ?
		ORDER BY priority DESC, sort_key DESC, id ASC
		LIMIT 1
	`, models.PriorityVIP))
	if err != nil && err != sql.ErrNoRows {
		return nil, err
	}

	// 2. When anchored to an active shard batch, pull strictly from the locked (item_type, shard)
	if item == nil && shardLocked && lockedType != "" {
		if !lockedIsDrip {
			item, err = d.scanQueueRow(d.conn.QueryRow(`
				SELECT `+cols+`
				FROM sync_queue
				WHERE status = 'pending'
				  AND item_type = ?
				  AND shard = ?
				  AND priority >= ?
				  AND priority < ?
				ORDER BY priority DESC, sort_key DESC, id ASC
				LIMIT 1
			`, lockedType, lockedShard, models.PriorityBatch, models.PriorityVIP))
		} else {
			item, err = d.scanQueueRow(d.conn.QueryRow(`
				SELECT `+cols+`
				FROM sync_queue
				WHERE status = 'pending'
				  AND item_type = ?
				  AND shard = ?
				  AND priority = ?
				  AND (SELECT MAX(priority) FROM sync_queue WHERE status = 'pending') = ?
				ORDER BY sort_key DESC, id ASC
				LIMIT 1
			`, lockedType, lockedShard, models.PriorityAutoActivate, models.PriorityAutoActivate))
		}
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
		if item == nil {
			// Anchor shard drained for this mode/tier; let caller flush current batch before switching shards/types
			return nil, nil
		}
	}

	// 3. Round-robin by preferredType among highest remaining priority tier (picks global #1 sort_key)
	if item == nil && preferredType != "" {
		item, err = d.scanQueueRow(d.conn.QueryRow(`
			SELECT `+cols+`
			FROM sync_queue
			WHERE status = 'pending'
			  AND priority = (SELECT MAX(priority) FROM sync_queue WHERE status = 'pending')
			  AND item_type = ?
			ORDER BY sort_key DESC, id ASC
			LIMIT 1
		`, preferredType))
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
	}

	// 4. Fallback to any pending task
	if item == nil {
		item, err = d.scanQueueRow(d.conn.QueryRow(`
			SELECT `+cols+`
			FROM sync_queue
			WHERE status = 'pending'
			ORDER BY priority DESC, sort_key DESC, id ASC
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
		return d.PopNextTaskForBatchMode(preferredType, lockedType, lockedShard, shardLocked, lockedIsDrip)
	}

	item.Status = "in_progress"
	item.UpdatedAt = nowTime
	return item, nil
}

func (d *DB) scanQueueRow(row *sql.Row) (*models.QueueItem, error) {
	var item models.QueueItem
	var lastErr sql.NullString
	err := row.Scan(
		&item.ID, &item.ItemType, &item.ItemID, &item.Action, &item.Priority, &item.SortKey, &item.Shard,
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

// RefreshPendingSortKeys recomputes sort_key on existing pending queue tasks using the active
// ingest and auto-activation ordering preferences so config changes reorder queued backlogs.
func (d *DB) RefreshPendingSortKeys(ingestOrder, autoActivateOrder string) (int64, error) {
	ingestFields := models.ParseIngestOrder(ingestOrder)
	autoTokens := models.ParseAutoActivateOrder(autoActivateOrder)
	autoHasAlpha := false
	for _, tok := range autoTokens {
		if tok == "alphabetical" {
			autoHasAlpha = true
			break
		}
	}

	rows, err := d.conn.Query(`
		SELECT sq.id, sq.action, sq.sort_key,
		       COALESCE(m.added_at, s.last_modified, 0),
		       COALESCE(m.year, s.year, 0),
		       COALESCE(m.rating, s.rating, '')
		FROM sync_queue sq
		LEFT JOIN movie_state m ON sq.item_type = 'movie' AND sq.item_id = m.movie_id
		LEFT JOIN series_state s ON sq.item_type = 'series' AND sq.item_id = s.series_id
		WHERE sq.status = 'pending'
	`)
	if err != nil {
		return 0, err
	}

	type sortUpdate struct {
		id      int
		sortKey int64
	}
	var updates []sortUpdate
	for rows.Next() {
		var id int
		var action string
		var oldSortKey, recentTS int64
		var year int
		var rating string
		if sErr := rows.Scan(&id, &action, &oldSortKey, &recentTS, &year, &rating); sErr != nil {
			rows.Close()
			return 0, sErr
		}

		var newKey int64
		if action == "activate" {
			if !autoHasAlpha && len(autoTokens) > 0 {
				newKey = models.ComputeSortKey(autoTokens, recentTS, year, rating)
			}
		} else {
			newKey = models.ComputeSortKey(ingestFields, recentTS, year, rating)
		}

		if newKey != oldSortKey {
			updates = append(updates, sortUpdate{id: id, sortKey: newKey})
		}
	}
	rErr := rows.Err()
	rows.Close()
	if rErr != nil {
		return 0, rErr
	}
	if len(updates) == 0 {
		return 0, nil
	}

	tx, err := d.conn.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`UPDATE sync_queue SET sort_key = ? WHERE id = ?`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()

	var updated int64
	for _, u := range updates {
		if _, err := stmt.Exec(u.sortKey, u.id); err != nil {
			return 0, err
		}
		updated++
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return updated, nil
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

// NormalizeAutoActivatePriorities demotes any queued non-VIP drip activation tasks
// (including legacy priority=15 rows from earlier builds) to PriorityAutoActivate.
func (d *DB) NormalizeAutoActivatePriorities() (int64, error) {
	res, err := d.conn.Exec(`
		UPDATE sync_queue
		SET priority = ?
		WHERE action = 'activate'
		  AND status IN ('pending', 'in_progress')
		  AND priority < ?
		  AND priority != ?;
	`, models.PriorityAutoActivate, models.PriorityVIP, models.PriorityAutoActivate)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// CountActiveTasksByTier returns active (pending/in_progress) counts split between
// tasks higher than PriorityAutoActivate and background drip activation tasks.
func (d *DB) CountActiveTasksByTier() (higherPriority, drip int, err error) {
	var higherNull, dripNull sql.NullInt64
	err = d.conn.QueryRow(`
		SELECT
			SUM(CASE WHEN priority > ? THEN 1 ELSE 0 END),
			SUM(CASE WHEN action = 'activate' AND priority <= ? THEN 1 ELSE 0 END)
		FROM sync_queue
		WHERE status IN ('pending', 'in_progress');
	`, models.PriorityAutoActivate, models.PriorityAutoActivate).Scan(&higherNull, &dripNull)
	if err != nil {
		return 0, 0, err
	}
	return int(higherNull.Int64), int(dripNull.Int64), nil
}

// HasPendingUrgentTasks returns true when any VIP, Reconcile, or Airing task is active in the queue.
func (d *DB) HasPendingUrgentTasks() (bool, error) {
	var count int
	err := d.conn.QueryRow(
		`SELECT COUNT(*) FROM sync_queue WHERE status IN ('pending', 'in_progress') AND priority >= ?`,
		models.PriorityAiring,
	).Scan(&count)
	return count > 0, err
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
		query = `SELECT id, item_type, item_id, action, priority, sort_key, shard, status, attempts, last_error, created_at, updated_at FROM sync_queue WHERE status = ? ORDER BY updated_at DESC LIMIT ?`
		rows, err = d.conn.Query(query, statusFilter, limit)
	} else {
		query = `SELECT id, item_type, item_id, action, priority, sort_key, shard, status, attempts, last_error, created_at, updated_at FROM sync_queue ORDER BY updated_at DESC LIMIT ?`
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
		if err := rows.Scan(&item.ID, &item.ItemType, &item.ItemID, &item.Action, &item.Priority, &item.SortKey, &item.Shard, &item.Status, &item.Attempts, &lastErr, &item.CreatedAt, &item.UpdatedAt); err == nil {
			if lastErr.Valid {
				item.LastError = lastErr.String
			}
			items = append(items, item)
		}
	}
	return items, rows.Err()
}
