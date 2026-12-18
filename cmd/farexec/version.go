package main

import "runtime/debug"

func versionString(info *debug.BuildInfo) string {
	version, revision, modified := "(devel)", "unknown", "unknown"
	if info != nil {
		if info.Main.Version != "" {
			version = info.Main.Version
		}
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				revision = setting.Value
			case "vcs.modified":
				modified = setting.Value
			}
		}
	}
	return "farexec " + version + " commit=" + revision + " dirty=" + modified
}
