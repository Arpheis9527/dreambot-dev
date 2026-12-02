//go:build !windows && !darwin

package main

// maybeCheckPCUpdate 该平台没有自动更新。
func maybeCheckPCUpdate() {}
