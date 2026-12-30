package eidas

// syncDirectory does nothing: Windows has no call that syncs a folder.
func syncDirectory(string) error { return nil }
