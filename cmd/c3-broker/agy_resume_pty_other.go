//go:build !linux && !darwin

package main

func supportsPTYDeferredPrompt() bool { return false }

func processAlive(pid int) bool { return pid > 0 }

func execAgyInteractiveDeferred(dir string, env []string, name string, args []string, prompt string) error {
	if prompt != "" {
		args = append(append([]string(nil), args...), "-i", prompt)
	}
	return execAgyCommand(dir, env, name, args...)
}
