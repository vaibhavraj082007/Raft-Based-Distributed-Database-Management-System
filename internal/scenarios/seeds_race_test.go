//go:build race

package scenarios

// The race detector is several times slower than a normal build. Keep the
// default multi-seed sweeps small under -race; the dedicated stress targets run
// the full seed count without the detector.
func init() {
	*kvSeeds = 5
	*bankSeeds = 5
}
