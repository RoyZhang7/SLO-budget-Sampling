package slobudget

import "testing"

// The second application (2026-11-29): Hotel Reservation's resource names carry a two-word variant suffix
// (frontend_service_hotel_pb_es_proc); the normaliser must read them like Social Network's.
func TestNormalizeServiceVariantSuffixes(t *testing.T) {
	for in, want := range map[string]string{
		"unknown_service:post_storage_service_pb_es_proc":   "poststorage",
		"unknown_service:frontend_service_hotel_pb_es_proc": "frontend",
		"search_service_hotel_pb_es_proc":                   "search",
		"geo_service_hotel_pb_es":                           "geo",
		"wrk2api_service_pb_es_proc":                        "wrk2api",
		"composepost":                                       "composepost",
	} {
		if got := NormalizeService(in); got != want {
			t.Fatalf("NormalizeService(%q) = %q, want %q", in, got, want)
		}
	}
}
