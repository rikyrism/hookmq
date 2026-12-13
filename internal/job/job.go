package job

import (
	"encoding/json"
	"errors"
	"strconv"
)

type Job struct {
	DeliveryID string `json:"delivery_id"`
	Attempt    int    `json:"attempt"`
}

func (j Job) Encode() ([]byte, error) { return json.Marshal(j) }

func (j Job) MessageID() string { return j.DeliveryID + "/" + strconv.Itoa(j.Attempt) }

func Decode(b []byte) (Job, error) {
	var j Job
	if err := json.Unmarshal(b, &j); err != nil {
		return j, err
	}
	if j.DeliveryID == "" || j.Attempt < 1 {
		return j, errors.New("invalid job")
	}
	return j, nil
}
