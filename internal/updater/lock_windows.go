package updater

// lockUpdateDir is never reached: updateForOS refuses Windows first.
func lockUpdateDir(string) (func(), error) { return func() {}, nil }
