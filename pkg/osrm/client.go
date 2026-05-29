package osrm

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// Client represents an OSRM HTTP client
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// RouteResponse represents OSRM route response
type RouteResponse struct {
	Code   string  `json:"code"`
	Routes []Route `json:"routes"`
	Waypoints []Waypoint `json:"waypoints"`
}

// Route represents a single route
type Route struct {
	Distance    float64       `json:"distance"`
	Duration    float64       `json:"duration"`
	Geometry    string        `json:"geometry"`
	Legs        []Leg         `json:"legs"`
	Weight      float64       `json:"weight"`
	WeightName  string        `json:"weight_name"`
}

// Leg represents a leg of a route
type Leg struct {
	Distance    float64       `json:"distance"`
	Duration    float64       `json:"duration"`
	Steps       []Step        `json:"steps"`
	Weight      float64       `json:"weight"`
	WeightName  string        `json:"weight_name"`
}

// Step represents a step in a route leg
type Step struct {
	Distance    float64       `json:"distance"`
	Duration    float64       `json:"duration"`
	Geometry    string        `json:"geometry"`
	Maneuver    Maneuver      `json:"maneuver"`
	Name        string        `json:"name"`
	Weight      float64       `json:"weight"`
	WeightName  string        `json:"weight_name"`
}

// Maneuver represents a maneuver in a step
type Maneuver struct {
	BearingBefore []int   `json:"bearing_before"`
	BearingAfter  []int   `json:"bearing_after"`
	Location      []float64 `json:"location"`
	Type          string   `json:"type"`
	Modifier      string   `json:"modifier"`
}

// Waypoint represents a waypoint
type Waypoint struct {
	Location []float64 `json:"location"`
	Name     string    `json:"name"`
	Hint     string    `json:"hint"`
}

// TableResponse represents OSRM table response
type TableResponse struct {
	Code    string      `json:"code"`
	Durations [][]float64 `json:"durations"`
	Distances [][]float64 `json:"distances"`
	Sources  []Waypoint  `json:"sources"`
	Targets  []Waypoint  `json:"targets"`
}

// NewClient creates a new OSRM client
func NewClient(baseURL string) *Client {
	return &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

// Route calculates a route between coordinates
func (c *Client) Route(ctx context.Context, coordinates [][]float64, options map[string]string) (*RouteResponse, error) {
	url := fmt.Sprintf("%s/route/v1/driving/", c.baseURL)
	
	// Add coordinates
	for i, coord := range coordinates {
		if i > 0 {
			url += ";"
		}
		url += fmt.Sprintf("%.6f,%.6f", coord[1], coord[0])
	}
	
	// Add options
	url += "?overview=false&alternatives=false"
	for key, value := range options {
		url += fmt.Sprintf("&%s=%s", key, value)
	}

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OSRM API returned status %d", resp.StatusCode)
	}

	var routeResp RouteResponse
	if err := json.NewDecoder(resp.Body).Decode(&routeResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return &routeResp, nil
}

// Table calculates distance and duration matrices
func (c *Client) Table(ctx context.Context, sources, targets [][]float64) (*TableResponse, error) {
	url := fmt.Sprintf("%s/table/v1/driving/", c.baseURL)
	
	// Add sources
	for i, coord := range sources {
		if i > 0 {
			url += ";"
		}
		url += fmt.Sprintf("%.6f,%.6f", coord[1], coord[0])
	}
	
	url += "/"
	
	// Add targets
	for i, coord := range targets {
		if i > 0 {
			url += ";"
		}
		url += fmt.Sprintf("%.6f,%.6f", coord[1], coord[0])
	}

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OSRM API returned status %d", resp.StatusCode)
	}

	var tableResp TableResponse
	if err := json.NewDecoder(resp.Body).Decode(&tableResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return &tableResp, nil
}

// Nearest finds the nearest road segment to coordinates
func (c *Client) Nearest(ctx context.Context, coordinate []float64) (*Waypoint, error) {
	url := fmt.Sprintf("%s/nearest/v1/driving/%.6f,%.6f", c.baseURL, coordinate[1], coordinate[0])
	
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OSRM API returned status %d", resp.StatusCode)
	}

	var nearestResp struct {
		Code      string     `json:"code"`
		Waypoints []Waypoint `json:"waypoints"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&nearestResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	if len(nearestResp.Waypoints) == 0 {
		return nil, fmt.Errorf("no waypoints found")
	}

	return &nearestResp.Waypoints[0], nil
}

// Match matches coordinates to the road network
func (c *Client) Match(ctx context.Context, coordinates [][]float64) (*RouteResponse, error) {
	url := fmt.Sprintf("%s/match/v1/driving/", c.baseURL)
	
	// Add coordinates
	for i, coord := range coordinates {
		if i > 0 {
			url += ";"
		}
		url += fmt.Sprintf("%.6f,%.6f", coord[1], coord[0])
	}
	
	url += "?overview=false&geometries=geojson"

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OSRM API returned status %d", resp.StatusCode)
	}

	var matchResp RouteResponse
	if err := json.NewDecoder(resp.Body).Decode(&matchResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return &matchResp, nil
}
