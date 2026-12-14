//go:build !linux && !darwin

package main

func platformProcessCWD(int) string {
	return ""
}
