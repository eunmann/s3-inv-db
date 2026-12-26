//go:build integration

package s3test

import "testing"

func TestFixtureBucketName(t *testing.T) {
	tests := []struct {
		name, key, tag, want string
	}{
		{name: "untagged", key: "realistic_sorted-1000000-16", want: "fixture-realistic-sorted-1000000-16"},
		{name: "base side", key: "realistic-1000000-16", tag: "80987F", want: "fixture-realistic-1000000-16-80987f"},
		{name: "head side", key: "realistic-1000000-16", tag: "head", want: "fixture-realistic-1000000-16-head"},
		{
			name: "longest", key: "two_classes_versions-parquet-10000000-128-abcdef", tag: "80987F",
			want: "fixture-two-classes-versions-parquet-10000000-128-abcdef-80987f",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := fixtureBucketName(tt.key, tt.tag); got != tt.want {
				t.Errorf("fixtureBucketName(%q, %q) = %q, want %q", tt.key, tt.tag, got, tt.want)
			}
			if len(tt.want) > maxBucketNameLen {
				t.Errorf("%q is longer than %d", tt.want, maxBucketNameLen)
			}
		})
	}
}
