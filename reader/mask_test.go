package reader

import "testing"

func TestMaskCredentials(t *testing.T) {
	list := []struct{ in, out string }{
		{`{"header":{"Authorization":["Bearer idcc_Ab-1_2345678"]},"id":1}`, `{"header":{"Authorization":["Bearer ***"]},"id":1}`},
		{`{"Authorization":["Basic dXNlcjpw+XNz/Q=="]}`, `{"Authorization":["Basic ***"]}`},
		{`{"authorization":["bearer  eyJh.eyJz.c2ln"]}`, `{"authorization":["bearer  ***"]}`},
		{`{"body":"basic set"}`, `{"body":"basic set"}`},
		{``, ``},
	}

	for i, df := range list {
		if out := string(maskCredentials([]byte(df.in))); out != df.out {
			t.Errorf(`[%d] got %q, expected %q`, i, out, df.out)
		}
	}
}
