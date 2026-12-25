//go:build !darwin && !windows

package hostid

func PlatformProcReaders() ProcReaders {
	return ProcReaders{Cmdline: readProcCmdline, PPID: readProcPPID}
}
