package notification

import "math/rand/v2"

func chaosFail(rate float64) bool { return rate > 0 && rand.Float64() < rate }
