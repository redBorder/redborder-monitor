package monitor

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeCA(t *testing.T, crt *x509.Certificate) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: crt.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func otherCA(t *testing.T) *x509.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "other"}, NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	crt, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return crt
}

func TestMetricProducer_HTTPCAFile(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()
	ca := writeCA(t, server.Certificate())
	// The certificate of httptest is valid for 127.0.0.1 but not for localhost
	otherName := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	empty := filepath.Join(t.TempDir(), "empty.crt")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		conf Conf
		ok   bool
	}{
		{"CA of the server", Conf{HttpEndpoint: server.URL, HttpCAFile: ca}, true},
		{"system CAs", Conf{HttpEndpoint: server.URL}, false},
		{"another CA", Conf{HttpEndpoint: server.URL, HttpCAFile: writeCA(t, otherCA(t))}, false},
		{"another name", Conf{HttpEndpoint: otherName, HttpCAFile: ca}, false},
		{"missing file", Conf{HttpEndpoint: server.URL, HttpCAFile: "/nonexistent"}, false},
		{"empty file", Conf{HttpEndpoint: server.URL, HttpCAFile: empty}, false},
		{"insecure", Conf{HttpEndpoint: server.URL, HttpInsecure: 1}, true},
	}
	check := func(t *testing.T, p *MetricProducer, ok bool) {
		t.Helper()
		resp, err := p.httpClient.Get(p.httpURL)
		if err == nil {
			resp.Body.Close()
		}
		if (err == nil) != ok {
			t.Errorf("expected ok=%v, got error %v", ok, err)
		}
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewMetricProducer(&Config{Conf: tt.conf})
			defer p.Close()
			check(t, p, tt.ok)
		})
		t.Run(tt.name+" after reload", func(t *testing.T) {
			// Starts with the opposite result, so the reload has to change it
			start := Conf{HttpEndpoint: tt.conf.HttpEndpoint, HttpInsecure: 1}
			if tt.ok {
				start = Conf{HttpEndpoint: tt.conf.HttpEndpoint}
			}
			p := NewMetricProducer(&Config{Conf: start})
			defer p.Close()
			check(t, p, !tt.ok)
			p.UpdateConfig(&Config{Conf: tt.conf})
			check(t, p, tt.ok)
		})
	}
}

func TestConf_HTTPCAFile(t *testing.T) {
	var conf Conf
	if err := conf.UnmarshalJSON([]byte(`{"http_insecure": false, "http_ca_file": "/ca.crt"}`)); err != nil {
		t.Fatal(err)
	}
	if conf.HttpCAFile != "/ca.crt" || conf.HttpInsecure != 0 {
		t.Errorf("unexpected values: %q %d", conf.HttpCAFile, conf.HttpInsecure)
	}
}
