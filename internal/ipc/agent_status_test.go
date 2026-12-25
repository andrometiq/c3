package ipc

import "testing"

func TestProgramOf(t *testing.T) {
	for command, want := range map[string]string{
		"A=1 B=x /usr/bin/curl -H secret":           "curl …",
		`PASSWORD="correct horse battery" ./x`:      "", // where the setting ends takes a shell to tell
		"PASSWORD='correct horse' ./x":              "",
		"PASSWORD=$(pass show horse) ./x":           "",
		"PASSWORD=`pass show horse` ./x":            "",
		`PASSWORD=correct\ horse ./x`:               "",
		"cd /work/shop && make all":                 "make …",
		`cd "/work/my shop"; cd web && A=1 npm run`: "npm …",
		"cd /work/shop\nmake all":                   "make …",
		`cd "/work/a; horse" && make`:               "make …",
		`cd "$(find horse; echo x)" && make`:        "cd …",
		`cd "/work/a\"; horse" && make`:             "cd …",
		"cd /work/shop":                             "cd …",
		"cdparanoia && x":                           "cdparanoia …",
	} {
		if got := ProgramOf(command); got != want {
			t.Errorf("%s: %q, want %q", command, got, want)
		}
	}
}
