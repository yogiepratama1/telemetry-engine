package domain

type TelemetryPayload struct {
	DeviceID   string  `json:"device_id"`
	Timestamp  int64   `json:"timestamp"`
	Lat        float64 `json:"lat"`
	Long       float64 `json:"long"`
	Speed      float64 `json:"speed"`
	EngineTemp int     `json:"engine_temp"`
}
