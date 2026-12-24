package server

// spareFiles is how many file descriptors are kept back for the storage engine.
const spareFiles = 256

// FitMaxClients lowers a client limit to what the process may have open. Clients
// that take the last file descriptor would keep the engine from starting a new
// log, and with that from accepting writes.
func FitMaxClients(want, listeners int) int {
	if limit, ok := fileLimit(); ok {
		return fitClients(want, listeners, limit)
	}
	return want
}

func fitClients(want, listeners int, limit uint64) int {
	room := (limit - min(spareFiles, limit/2)) / uint64(listeners)
	return int(max(1, min(uint64(want), room)))
}
