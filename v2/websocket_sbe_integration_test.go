//go:build integration

package binance

import (
	"os"
	"testing"
	"time"
)

// TestSBEBestBidAskIntegration uses only an Ed25519 API key for Spot mainnet.
func TestSBEBestBidAskIntegration(t *testing.T) {
	apiKey := os.Getenv("BINANCE_SBE_API_KEY")
	if apiKey == "" {
		t.Skip("set BINANCE_SBE_API_KEY to test live SBE subscriptions")
	}
	testnet, demo := UseTestnet, UseDemo
	UseTestnet, UseDemo = false, false
	defer func() { UseTestnet, UseDemo = testnet, demo }()

	for _, test := range []struct {
		name    string
		symbols []string
	}{
		{"single", []string{"BTCUSDT"}},
		{"combined", []string{"BTCUSDT", "ETHUSDT"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			events := make(chan *WsSBEBestBidAskEvent, 64)
			errs := make(chan error, 1)
			handler := func(e *WsSBEBestBidAskEvent) {
				select {
				case events <- e:
				default:
				}
			}
			errHandler := func(err error) {
				select {
				case errs <- err:
				default:
				}
			}
			var done, stop chan struct{}
			var err error
			if len(test.symbols) == 1 {
				done, stop, err = WsSBEBestBidAskServe(test.symbols[0], apiKey, handler, errHandler)
			} else {
				done, stop, err = WsCombinedSBEBestBidAskServe(test.symbols, apiKey, handler, errHandler)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				close(stop)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("stream failed to stop")
				}
			}()

			lastID := make(map[string]int64)
			updates := make(map[string]int)
			for _, symbol := range test.symbols {
				lastID[symbol] = 0
			}
			timeout := time.After(30 * time.Second)
			for remaining := len(test.symbols); remaining > 0; {
				select {
				case err := <-errs:
					t.Fatal(err)
				case <-timeout:
					t.Fatalf("timed out waiting for two updates per symbol, last IDs: %v", lastID)
				case e := <-events:
					prev, ok := lastID[e.Symbol]
					if !ok || e.EventTime < 1e15 || e.EventTime >= 1e16 ||
						e.BidPrice <= 0 || e.AskPrice <= e.BidPrice || e.BidQty <= 0 || e.AskQty <= 0 {
						t.Fatalf("invalid quote: %+v", e)
					}
					if e.BookUpdateID <= prev {
						t.Fatalf("%s: update ID did not increase from %d to %d", e.Symbol, prev, e.BookUpdateID)
					}
					lastID[e.Symbol] = e.BookUpdateID
					updates[e.Symbol]++
					if updates[e.Symbol] == 2 {
						t.Logf("%s: update %d -> %d, quote %+v", e.Symbol, prev, e.BookUpdateID, e.BookTicker())
						remaining--
					}
				}
			}
		})
	}
}
