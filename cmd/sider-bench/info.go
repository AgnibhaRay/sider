package main

import (
	"sort"
	"strings"
)

// parseInfo returns the fields of an INFO reply that say what was measured and
// how durable it is: versions, the Persistence section, and any field that
// names syncing or the WAL.
func parseInfo(info string) map[string]string {
	fields := make(map[string]string)
	section := ""
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if name, ok := strings.CutPrefix(line, "#"); ok {
			section = strings.ToLower(strings.TrimSpace(name))
			continue
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		if section == "persistence" || key == "version" || strings.HasSuffix(key, "_version") ||
			strings.Contains(key, "sync") || strings.Contains(key, "wal_") {
			fields[key] = value
		}
	}
	return fields
}

// readSettings asks a target for its settings. Anything it does not support is
// left out.
func readSettings(c *conn) (map[string]string, error) {
	settings := make(map[string]string)
	c.send("INFO")
	c.send("CONFIG", "GET", "appendfsync") // Redis leaves these out of INFO
	c.send("CONFIG", "GET", "save")
	if err := c.flush(); err != nil {
		return nil, err
	}
	for i := range 3 {
		rep, err := c.read()
		if err != nil {
			return nil, err
		}
		switch {
		case i == 0 && rep.kind == '$':
			settings = parseInfo(string(rep.data))
		case i > 0 && rep.kind == '*' && len(rep.elems) == 2:
			settings[string(rep.elems[0].data)] = string(rep.elems[1].data)
		}
	}
	return settings, nil
}

// durability says in one line what an acknowledged write survives, as far as
// the target reports it.
func durability(settings map[string]string) string {
	switch settings["aof_enabled"] {
	case "1":
		return "append-only file, appendfsync=" + orUnknown(settings["appendfsync"])
	case "0":
		if save := settings["save"]; save != "" {
			return "no append-only file, snapshots only (save " + save + "): a crash loses recent acknowledged writes"
		}
		return "no append-only file: a crash loses recent acknowledged writes"
	}
	var parts []string
	for key, value := range settings {
		if strings.Contains(key, "sync") && strings.TrimLeft(value, "0123456789") != "" { // a mode, not a counter
			parts = append(parts, key+"="+value)
		}
	}
	if len(parts) == 0 {
		return "not reported by the target"
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}
