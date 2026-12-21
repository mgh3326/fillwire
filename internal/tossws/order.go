package tossws

import "encoding/json"

// OrderObservation exposes the subset of an order record used by the refresh
// signal and comparison tool without changing the recorder's JSONL encoding.
type OrderObservation struct {
	Event      string `json:"event"`
	AccountSeq string `json:"accountSeq"`
	Order      struct {
		ID        string `json:"orderId"`
		Symbol    string `json:"symbol"`
		Execution struct {
			FilledQuantity string `json:"filledQuantity"`
		} `json:"execution"`
	} `json:"order"`
}

func (r Record) OrderObservation() (OrderObservation, bool) {
	var order OrderObservation
	ok := r.Kind == "order" && json.Unmarshal(r.Data, &order) == nil && order.Order.ID != ""
	return order, ok
}

func (o OrderObservation) IsFill() bool {
	return o.Event == "PARTIAL_FILL" || o.Event == "FILL"
}
