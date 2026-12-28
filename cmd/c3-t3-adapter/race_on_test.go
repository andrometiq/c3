//go:build race

package main

import "time"

const longAnswerLimit = 500 * time.Millisecond
