package main

import (
	"fmt"
	"math"
	"math/rand"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestThreshold(t *testing.T) {
	v := make([]float64, window)
	for i := range v {
		v[i] = 99 + float64(i%2)*2
	}
	if analyze(v, 102).Anomaly || !analyze(v, 102.01).Anomaly || !analyze(v, 97).Anomaly {
		t.Fatal("strict 2 sigma")
	}
	if analyze(v[:49], 500).Anomaly {
		t.Fatal("warmup")
	}
	z := make([]float64, window)
	if !analyze(z, 1).Anomaly || analyze(z, 0).Anomaly {
		t.Fatal("flat window")
	}
}
func TestInvalid(t *testing.T) {
	for _, body := range []string{"{}", `{"timestamp":"2026-01-01T00:00:00Z","cpu":101,"rps":1}`, `{"timestamp":"2026-01-01T00:00:00Z","cpu":50,"rps":-1}`, strings.Repeat("x", 5000)} {
		req := httptest.NewRequest("POST", "/analyze", strings.NewReader(body))
		w := httptest.NewRecorder()
		new(service).ingest(w, req)
		if w.Code != 400 {
			t.Fatal(w.Code)
		}
	}
}
func TestSynthetic(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	var vs []float64
	var correct, tp, fp, tn, fn int
	var ape float64
	for i := 0; i < 10050; i++ {
		x := 500 + 12*math.Sin(float64(i)/150) + rng.NormFloat64()*15
		spike := i%113 == 80
		if spike {
			x += 200
		}
		r := analyze(vs, x)
		if r.Ready {
			e := math.Abs(x-r.Forecast) / x
			ape += e
			if e <= .1 {
				correct++
			}
			switch {
			case spike && r.Anomaly:
				tp++
			case spike:
				fn++
			case r.Anomaly:
				fp++
			default:
				tn++
			}
		}
		vs = append(vs, x)
		if len(vs) > window {
			vs = vs[1:]
		}
	}
	accuracy := float64(correct) / 100
	fpr := 100 * float64(fp) / float64(fp+tn)
	fmt.Printf("seed=42  evaluated=10000  warmup=50\nwithin 10%% = %.2f%%  MAPE = %.2f%%\nTP=%d  FP=%d  TN=%d  FN=%d  FPR=%.2f%%  recall=%.2f%%\n", accuracy, ape/100, tp, fp, tn, fn, fpr, 100*float64(tp)/float64(tp+fn))
	if accuracy <= 70 || fpr >= 10 || tp == 0 {
		t.Fatal("quality target missed")
	}
}
