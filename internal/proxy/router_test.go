package proxy

import "testing"

func TestRouterLongestPrefixAndBoundaries(t *testing.T) {
	r := NewRouter([]*Route{
		{ID: "root", PathPrefix: "/"},
		{ID: "user-singular", PathPrefix: "/api/v1/user"},
		{ID: "users-v1", PathPrefix: "/api/v1/users"},
		{ID: "users-admin", PathPrefix: "/api/v1/users/admin"},
	})

	cases := []struct {
		path   string
		wantID string
	}{
		{"/api/v1/users/admin/panel", "users-admin"},
		{"/api/v1/users", "users-v1"},
		{"/api/v1/users/42", "users-v1"},
		{"/api/v1/user/42", "user-singular"},
		// Must NOT match /api/v1/user because of segment boundary.
		{"/api/v1/userprofile", "root"},
		{"/health", "root"},
	}

	for _, tc := range cases {
		got := r.Match(tc.path)
		if got == nil {
			t.Fatalf("path %q: expected %q, got nil", tc.path, tc.wantID)
		}
		if got.ID != tc.wantID {
			t.Errorf("path %q: got route %q, want %q", tc.path, got.ID, tc.wantID)
		}
	}
}

func TestStripPathPrefix(t *testing.T) {
	cases := []struct {
		path   string
		prefix string
		want   string
	}{
		{"/api/v1/orders", "/api/v1/orders", "/"},
		{"/api/v1/orders/", "/api/v1/orders", "/"},
		{"/api/v1/orders/123", "/api/v1/orders", "/123"},
		{"/api/v1/orders/123/items", "/api/v1/orders/", "/123/items"},
		{"/anything", "/", "/anything"},
	}

	for _, tc := range cases {
		if got := stripPathPrefix(tc.path, tc.prefix); got != tc.want {
			t.Errorf("stripPathPrefix(%q, %q) = %q, want %q", tc.path, tc.prefix, got, tc.want)
		}
	}
}
