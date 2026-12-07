package model

import "time"

func ValidLatitude(value float64) bool {
	return value >= -90 && value <= 90
}

func ValidLongitude(value float64) bool {
	return value >= -180 && value <= 180
}

func ValidPrice(value int64) bool {
	return value >= 0
}

func ValidRecordedAt(value, now time.Time) bool {
	return !value.After(now.Add(time.Minute))
}
