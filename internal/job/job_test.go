package job

import "testing"

func TestRoundTrip(t *testing.T) {
	j := Job{DeliveryID: "dlv_1", Attempt: 3}
	b, err := j.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil || got != j {
		t.Fatalf("%+v %v", got, err)
	}
	if j.MessageID() != "dlv_1/3" {
		t.Fatal(j.MessageID())
	}
	for _, bad := range []string{`{}`, `{"delivery_id":"x","attempt":0}`, `nope`} {
		if _, err := Decode([]byte(bad)); err == nil {
			t.Errorf("expected error for %s", bad)
		}
	}
}
