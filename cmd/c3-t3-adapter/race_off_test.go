//go:build !race

package main

import "time"

const longAnswerLimit = 50 * time.Millisecond
