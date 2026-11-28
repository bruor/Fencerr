package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"dp2strm/pkg/models"
)

var (
	ErrRateLimited = fmt.Errorf("HTTP 429 Too Many Requests (Rate Limited)")
	ErrNotFound    = fmt.Errorf("HTTP 404 Not Found")
)

// Client handles REST API interactions with the Dispatcharr server.
type Client struct {
	baseURL      string
	apiKey       string
	ordering     string
	excludeAdult bool
	httpClient   *http.Client
}

// NewClient initializes a new Dispatcharr REST API Client with optional ordering.
func NewClient(baseURL, apiKey string, ordering ...string) *Client {
	normalized := strings.TrimRight(baseURL, "/")
	ord := "-created_at"
	if len(ordering) > 0 && ordering[0] != "" {
		ord = ordering[0]
	}
	return &Client{
		baseURL:      normalized,
		apiKey:       apiKey,
		ordering:     ord,
		excludeAdult: false,
		httpClient: &http.Client{
			Timeout: 120 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 50,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

// SetOrdering sets the server-side ordering query parameter (e.g. "-updated_at,-id").
func (c *Client) SetOrdering(ordering string) {
	c.ordering = ordering
}

// SetExcludeAdult sets whether to append is_adult=false to movie queries.
func (c *Client) SetExcludeAdult(exclude bool) {
	c.excludeAdult = exclude
}

func (c *Client) doRequest(ctx context.Context, method, path string, query url.Values) (*http.Response, error) {
	reqURL := c.baseURL + path
	if len(query) > 0 {
		reqURL += "?" + query.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, method, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("X-API-Key", c.apiKey)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "dp2strm/1.0")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %w", err)
	}

	if resp.StatusCode == http.StatusTooManyRequests {
		resp.Body.Close()
		return nil, ErrRateLimited
	}

	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		return nil, ErrNotFound
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body.Close()
		return nil, fmt.Errorf("HTTP error %d: %s", resp.StatusCode, resp.Status)
	}

	return resp, nil
}

// decodePaginatedOrArray decodes either a DRF paginated object {"results": [...]} or a raw JSON array [...].
func decodePaginatedOrArray[T any](bodyBytes []byte) (*models.PaginatedResponse[T], error) {
	var paginated models.PaginatedResponse[T]
	if err := json.Unmarshal(bodyBytes, &paginated); err == nil && paginated.Results != nil {
		return &paginated, nil
	}

	var list []T
	if err := json.Unmarshal(bodyBytes, &list); err == nil {
		return &models.PaginatedResponse[T]{
			Count:   len(list),
			Next:    nil,
			Results: list,
		}, nil
	}

	return nil, fmt.Errorf("unexpected JSON payload")
}

// FetchMoviePage retrieves movies from GET /api/vod/movies/ supporting both paginated and raw array responses.
func (c *Client) FetchMoviePage(ctx context.Context, page, pageSize int) (*models.PaginatedResponse[models.Movie], error) {
	query := url.Values{}
	query.Set("page", fmt.Sprintf("%d", page))
	query.Set("page_size", fmt.Sprintf("%d", pageSize))
	if c.ordering != "" {
		query.Set("ordering", c.ordering)
	}
	if c.excludeAdult {
		query.Set("is_adult", "false")
	}

	resp, err := c.doRequest(ctx, http.MethodGet, "/api/vod/movies/", query)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read movie page body: %w", err)
	}

	parsed, err := decodePaginatedOrArray[models.Movie](bodyBytes)
	if err == nil {
		return parsed, nil
	}

	snippet := string(bodyBytes)
	if len(snippet) > 200 {
		snippet = snippet[:200] + "..."
	}
	log.Printf("[Client] Error: /api/vod/movies/ page %d returned invalid JSON (%d bytes): %s", page, len(bodyBytes), snippet)
	return nil, fmt.Errorf("failed to parse /api/vod/movies/ page %d response (%d bytes): %s", page, len(bodyBytes), snippet)
}

// SearchMovies queries GET /api/vod/movies/?search=... for matching movies.
func (c *Client) SearchMovies(ctx context.Context, searchQuery string) ([]models.Movie, error) {
	query := url.Values{}
	query.Set("search", searchQuery)
	query.Set("page_size", "25")
	if c.excludeAdult {
		query.Set("is_adult", "false")
	}

	resp, err := c.doRequest(ctx, http.MethodGet, "/api/vod/movies/", query)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read movie search body: %w", err)
	}

	parsed, err := decodePaginatedOrArray[models.Movie](bodyBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse movie search response: %w", err)
	}
	return parsed.Results, nil
}

// FetchSingleMovie retrieves a single movie by ID via GET /api/vod/movies/{id}/
func (c *Client) FetchSingleMovie(ctx context.Context, movieID int) (*models.Movie, error) {
	path := fmt.Sprintf("/api/vod/movies/%d/", movieID)
	resp, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var movie models.Movie
	if err := json.NewDecoder(resp.Body).Decode(&movie); err != nil {
		return nil, fmt.Errorf("failed to decode movie JSON for ID %d: %w", movieID, err)
	}

	return &movie, nil
}

// FetchMovieProviders retrieves provider streams for a movie via GET /api/vod/movies/{id}/providers/
func (c *Client) FetchMovieProviders(ctx context.Context, movieID int) ([]models.ProviderRelation, error) {
	path := fmt.Sprintf("/api/vod/movies/%d/providers/", movieID)
	resp, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read movie providers body: %w", err)
	}

	// 1. Try decoding as direct JSON array [...]
	var relations []models.ProviderRelation
	if err := json.Unmarshal(bodyBytes, &relations); err == nil {
		return relations, nil
	}

	// 2. Try decoding as paginated object {"results": [...]}
	var paginated struct {
		Results []models.ProviderRelation `json:"results"`
	}
	if err := json.Unmarshal(bodyBytes, &paginated); err == nil {
		return paginated.Results, nil
	}

	return nil, fmt.Errorf("failed to parse movie providers response for movie ID %d", movieID)
}

// TriggerMovieProviderInfo fetches detailed provider info via GET /api/vod/movies/{id}/provider-info/
func (c *Client) TriggerMovieProviderInfo(ctx context.Context, movieID, relationID int) (map[string]any, error) {
	path := fmt.Sprintf("/api/vod/movies/%d/provider-info/", movieID)
	query := url.Values{}
	if relationID > 0 {
		query.Set("relation_id", fmt.Sprintf("%d", relationID))
	}

	resp, err := c.doRequest(ctx, http.MethodGet, path, query)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode provider info JSON: %w", err)
	}

	return result, nil
}

// FetchSeriesPage retrieves a single page of TV series from GET /api/vod/series/ supporting both paginated and raw array responses.
func (c *Client) FetchSeriesPage(ctx context.Context, page, pageSize int) (*models.PaginatedResponse[models.Series], error) {
	query := url.Values{}
	query.Set("page", fmt.Sprintf("%d", page))
	query.Set("page_size", fmt.Sprintf("%d", pageSize))
	if c.ordering != "" {
		query.Set("ordering", c.ordering)
	}

	resp, err := c.doRequest(ctx, http.MethodGet, "/api/vod/series/", query)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read series page body: %w", err)
	}

	parsed, err := decodePaginatedOrArray[models.Series](bodyBytes)
	if err == nil {
		return parsed, nil
	}

	snippet := string(bodyBytes)
	if len(snippet) > 200 {
		snippet = snippet[:200] + "..."
	}
	log.Printf("[Client] Error: /api/vod/series/ page %d returned invalid JSON (%d bytes): %s", page, len(bodyBytes), snippet)
	return nil, fmt.Errorf("failed to parse /api/vod/series/ page %d response (%d bytes): %s", page, len(bodyBytes), snippet)
}

// SearchSeries queries GET /api/vod/series/?search=... for matching TV series.
func (c *Client) SearchSeries(ctx context.Context, searchQuery string) ([]models.Series, error) {
	query := url.Values{}
	query.Set("search", searchQuery)
	query.Set("page_size", "25")

	resp, err := c.doRequest(ctx, http.MethodGet, "/api/vod/series/", query)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read series search body: %w", err)
	}

	parsed, err := decodePaginatedOrArray[models.Series](bodyBytes)
	if err != nil {
		return nil, fmt.Errorf("failed to parse series search response: %w", err)
	}
	return parsed.Results, nil
}

// FetchSingleSeries retrieves a single series by ID via GET /api/vod/series/{id}/
func (c *Client) FetchSingleSeries(ctx context.Context, seriesID int) (*models.Series, error) {
	path := fmt.Sprintf("/api/vod/series/%d/", seriesID)
	resp, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var series models.Series
	if err := json.NewDecoder(resp.Body).Decode(&series); err != nil {
		return nil, fmt.Errorf("failed to decode series JSON for ID %d: %w", seriesID, err)
	}

	return &series, nil
}

// FetchSeriesEpisodes retrieves episodes for a series via GET /api/vod/series/{id}/episodes/
func (c *Client) FetchSeriesEpisodes(ctx context.Context, seriesID int) ([]models.Episode, error) {
	path := fmt.Sprintf("/api/vod/series/%d/episodes/", seriesID)
	resp, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read series episodes body: %w", err)
	}

	trimmed := bytes.TrimSpace(bodyBytes)
	if len(trimmed) == 0 || string(trimmed) == "[]" || string(trimmed) == "{}" || string(trimmed) == "null" {
		return []models.Episode{}, nil
	}

	// 1. Try decoding as direct JSON array [...]
	var episodes []models.Episode
	if err := json.Unmarshal(bodyBytes, &episodes); err == nil {
		return episodes, nil
	}

	// 2. Try decoding as paginated object {"results": [...]}
	var paginated struct {
		Results []models.Episode `json:"results"`
	}
	if err := json.Unmarshal(bodyBytes, &paginated); err == nil && paginated.Results != nil {
		return paginated.Results, nil
	}

	// 3. Try decoding as XC nested map {"episodes": {"1": [...], "2": [...]}}
	var xcObj struct {
		Episodes map[string][]models.Episode `json:"episodes"`
	}
	if err := json.Unmarshal(bodyBytes, &xcObj); err == nil && xcObj.Episodes != nil {
		var allEps []models.Episode
		for _, seasonEps := range xcObj.Episodes {
			allEps = append(allEps, seasonEps...)
		}
		return allEps, nil
	}

	// 4. Try decoding as {"episodes": [...]}
	var xcArray struct {
		Episodes []models.Episode `json:"episodes"`
	}
	if err := json.Unmarshal(bodyBytes, &xcArray); err == nil && xcArray.Episodes != nil {
		return xcArray.Episodes, nil
	}

	// 5. Try decoding as direct map[string][]models.Episode
	var seasonsMap map[string][]models.Episode
	if err := json.Unmarshal(bodyBytes, &seasonsMap); err == nil && seasonsMap != nil {
		var allEps []models.Episode
		for _, seasonEps := range seasonsMap {
			allEps = append(allEps, seasonEps...)
		}
		return allEps, nil
	}

	return nil, fmt.Errorf("failed to parse series episodes response for series ID %d: %s", seriesID, string(bodyBytes))
}

// FetchSeriesProviders retrieves provider relations for a series via GET /api/vod/series/{id}/providers/
func (c *Client) FetchSeriesProviders(ctx context.Context, seriesID int) ([]models.ProviderRelation, error) {
	path := fmt.Sprintf("/api/vod/series/%d/providers/", seriesID)
	resp, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read series providers body: %w", err)
	}

	// 1. Try decoding as direct JSON array [...]
	var relations []models.ProviderRelation
	if err := json.Unmarshal(bodyBytes, &relations); err == nil {
		return relations, nil
	}

	// 2. Try decoding as paginated object {"results": [...]}
	var paginated struct {
		Results []models.ProviderRelation `json:"results"`
	}
	if err := json.Unmarshal(bodyBytes, &paginated); err == nil {
		return paginated.Results, nil
	}

	return nil, fmt.Errorf("failed to parse series providers response for series ID %d", seriesID)
}

// TriggerSeriesProviderInfo fetches detailed provider info via GET /api/vod/series/{id}/provider-info/
// This prompts Dispatcharr to lazily pull the episode list from the upstream XC provider if not yet cached.
func (c *Client) TriggerSeriesProviderInfo(ctx context.Context, seriesID, relationID int) (map[string]any, error) {
	path := fmt.Sprintf("/api/vod/series/%d/provider-info/", seriesID)
	query := url.Values{}
	query.Set("include_episodes", "true")
	if relationID > 0 {
		query.Set("relation_id", fmt.Sprintf("%d", relationID))
	}

	resp, err := c.doRequest(ctx, http.MethodGet, path, query)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode series provider info JSON: %w", err)
	}

	return result, nil
}

// FetchMyProfile retrieves the authenticated user's profile and XC streaming credentials from GET /api/accounts/users/me/
func (c *Client) FetchMyProfile(ctx context.Context) (username, xcPassword string, err error) {
	resp, err := c.doRequest(ctx, http.MethodGet, "/api/accounts/users/me/", nil)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()

	var data struct {
		Username         string `json:"username"`
		CustomProperties struct {
			XCPassword string `json:"xc_password"`
		} `json:"custom_properties"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return "", "", fmt.Errorf("failed to decode user profile: %w", err)
	}

	return data.Username, data.CustomProperties.XCPassword, nil
}

// FetchCategories retrieves VOD categories from GET /api/vod/categories/
// Optional categoryType can be "movie" or "series".
func (c *Client) FetchCategories(ctx context.Context, categoryType ...string) ([]models.Category, error) {
	var query url.Values
	if len(categoryType) > 0 && categoryType[0] != "" {
		query = url.Values{}
		query.Set("category_type", categoryType[0])
	}

	resp, err := c.doRequest(ctx, http.MethodGet, "/api/vod/categories/", query)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read categories body: %w", err)
	}

	// 1. Try decoding as paginated object {"results": [...]}
	var paginated struct {
		Results []models.Category `json:"results"`
	}
	if err := json.Unmarshal(bodyBytes, &paginated); err == nil && paginated.Results != nil {
		return paginated.Results, nil
	}

	// 2. Try decoding as direct JSON array [...]
	var list []models.Category
	if err := json.Unmarshal(bodyBytes, &list); err == nil {
		return list, nil
	}

	return nil, fmt.Errorf("failed to parse /api/vod/categories/ response")
}

// FetchItemIDsByCategory retrieves all item IDs belonging to a given category name.
// itemType should be "movies" or "series".
func (c *Client) FetchItemIDsByCategory(ctx context.Context, itemType string, categoryName string) ([]int, error) {
	var ids []int
	page := 1
	pageSize := 100
	endpoint := fmt.Sprintf("/api/vod/%s/", itemType)

	type ItemStub struct {
		ID int `json:"id"`
	}

	for {
		query := url.Values{}
		query.Set("category", categoryName)
		query.Set("page", fmt.Sprintf("%d", page))
		query.Set("page_size", fmt.Sprintf("%d", pageSize))

		resp, err := c.doRequest(ctx, http.MethodGet, endpoint, query)
		if err != nil {
			return nil, err
		}

		bodyBytes, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}

		var paginated struct {
			Count   int        `json:"count"`
			Next    *string    `json:"next"`
			Results []ItemStub `json:"results"`
		}
		if err := json.Unmarshal(bodyBytes, &paginated); err == nil && paginated.Results != nil {
			for _, item := range paginated.Results {
				ids = append(ids, item.ID)
			}
			if paginated.Next == nil || len(paginated.Results) == 0 {
				break
			}
			page++
			continue
		}

		var list []ItemStub
		if err := json.Unmarshal(bodyBytes, &list); err == nil {
			for _, item := range list {
				ids = append(ids, item.ID)
			}
			break
		}

		break
	}

	return ids, nil
}
