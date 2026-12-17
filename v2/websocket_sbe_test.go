package binance

import (
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func bestBidAskFrame(t *testing.T) []byte {
	t.Helper()
	// stream_1_0.xml: header, timestamp and update ID, exponents, four mantissas, symbol.
	frame, err := hex.DecodeString("3200112701000000" +
		"15cd29f6b540060072f3c8f4e5000000fef8" +
		"ba789a0000000000204bbc0000000000bb789a00000000000100000000002000" +
		"0742544355534454")
	require.NoError(t, err)
	return frame
}

func TestSBEBestBidAskDecode(t *testing.T) {
	frame := bestBidAskFrame(t)
	event, err := decodeSBEBestBidAsk(frame)
	require.NoError(t, err)
	require.Equal(t, &WsSBEBestBidAskEvent{
		EventTime: 1760000123456789, BookUpdateID: 987654321010, Symbol: "BTCUSDT",
		PriceExponent: -2, QtyExponent: -8,
		BidPrice: 10123450, BidQty: 12340000, AskPrice: 10123451, AskQty: 9007199254740993,
	}, event)
	require.Equal(t, WsBookTickerEvent{
		UpdateID: 987654321010, Symbol: "BTCUSDT",
		BestBidPrice: "101234.5", BestBidQty: "0.1234",
		BestAskPrice: "101234.51", BestAskQty: "90071992.54740993",
	}, event.BookTicker())

	copy(frame[59:], "币USDT")
	frame[24], frame[25] = 1, 0
	event, err = decodeSBEBestBidAsk(frame)
	require.NoError(t, err)
	require.Equal(t, "币USDT", event.Symbol)
	require.Equal(t, "101234500", event.BookTicker().BestBidPrice)
	require.Equal(t, "12340000", event.BookTicker().BestBidQty)
}

func TestSBEBestBidAskInvalidFrame(t *testing.T) {
	frame := bestBidAskFrame(t)
	for n := 0; n < len(frame); n++ {
		_, err := decodeSBEBestBidAsk(frame[:n])
		require.Errorf(t, err, "truncated to %d bytes", n)
	}
	for _, test := range []struct {
		name   string
		offset int
		value  byte
	}{
		{"short block", 0, 49},
		{"trade template", 2, 0x10},
		{"wrong schema", 4, 2},
		{"unsupported version", 6, 1},
		{"missing symbol", 58, 0},
		{"trailing data", 58, 6},
		{"invalid UTF-8", 59, 0xff},
	} {
		t.Run(test.name, func(t *testing.T) {
			frame := bestBidAskFrame(t)
			frame[test.offset] = test.value
			_, err := decodeSBEBestBidAsk(frame)
			require.Error(t, err)
		})
	}
}

func isolateSBEEndpoints(t *testing.T) {
	t.Helper()
	mainURL, testURL := BaseWsSBEMainURL, BaseWsSBETestnetURL
	testnet, demo := UseTestnet, UseDemo
	t.Cleanup(func() {
		BaseWsSBEMainURL, BaseWsSBETestnetURL = mainURL, testURL
		UseTestnet, UseDemo = testnet, demo
	})
	BaseWsSBEMainURL, BaseWsSBETestnetURL = "", ""
	UseTestnet, UseDemo = false, false
}

func TestSBEBestBidAskServe(t *testing.T) {
	for _, test := range []struct {
		name    string
		testnet bool
		path    string
	}{
		{"single", false, "/ws/btcusdt@bestBidAsk"},
		{"combined", true, "/stream?streams=btcusdt@bestBidAsk/ethusdt@bestBidAsk/%E5%B8%81usdt@bestBidAsk"},
	} {
		t.Run(test.name, func(t *testing.T) {
			isolateSBEEndpoints(t)
			frame := bestBidAskFrame(t)
			pong := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.RequestURI != test.path || r.Header.Get("X-MBX-APIKEY") != "test-key" {
					t.Error("incorrect subscription URL or API key header")
					http.Error(w, "invalid subscription", http.StatusBadRequest)
					return
				}
				upgrader := websocket.Upgrader{}
				c, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				c.SetPongHandler(func(data string) error {
					pong <- data
					return nil
				})
				c.WriteMessage(websocket.PingMessage, []byte("ping-payload"))
				c.WriteMessage(websocket.TextMessage, []byte(`{"result":null,"id":1}`))
				c.WriteMessage(websocket.TextMessage, []byte(`{"code":2,"msg":"bad subscription"}`))
				c.WriteMessage(websocket.TextMessage, []byte(`{"e":"serverShutdown","E":1770123456789,"T":1770124000000}`))
				c.WriteMessage(websocket.BinaryMessage, frame[:10])
				c.WriteMessage(websocket.BinaryMessage, frame)
				c.ReadMessage() // process the pong and wait for the client to stop
			}))
			defer server.Close()
			baseURL := "ws" + strings.TrimPrefix(server.URL, "http")
			UseTestnet = test.testnet
			if UseTestnet {
				BaseWsSBETestnetURL = baseURL
			} else {
				BaseWsSBEMainURL = baseURL
			}

			events := make(chan *WsSBEBestBidAskEvent, 1)
			errs := make(chan error, 8)
			handler := func(e *WsSBEBestBidAskEvent) { events <- e }
			errHandler := func(err error) { errs <- err }
			var done, stop chan struct{}
			var err error
			if test.testnet {
				done, stop, err = WsCombinedSBEBestBidAskServe([]string{"BTCUSDT", "EthUsdt", "币USDT"}, "test-key", handler, errHandler)
			} else {
				done, stop, err = WsSBEBestBidAskServe("BTCUSDT", "test-key", handler, errHandler)
			}
			require.NoError(t, err)
			defer func() {
				close(stop)
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("stream failed to stop")
				}
				require.Empty(t, errs)
			}()
			select {
			case event := <-events:
				require.Equal(t, "BTCUSDT", event.Symbol)
			case <-time.After(3 * time.Second):
				t.Fatal("no quote received")
			}
			require.Len(t, errs, 3)
			require.ErrorContains(t, <-errs, "bad subscription")
			require.ErrorContains(t, <-errs, "serverShutdown")
			require.ErrorContains(t, <-errs, "truncated")
			select {
			case data := <-pong:
				require.Equal(t, "ping-payload", data)
			case <-time.After(3 * time.Second):
				t.Fatal("missing pong")
			}
		})
	}
}

func TestSBEBestBidAskConcurrentClose(t *testing.T) {
	isolateSBEEndpoints(t)
	// A client stop may coincide with the server closing the connection.
	disconnect := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		<-disconnect
		c.Close()
	}))
	defer server.Close()
	BaseWsSBEMainURL = "ws" + strings.TrimPrefix(server.URL, "http")

	done, stop, err := WsSBEBestBidAskServe("BTCUSDT", "test-key", func(*WsSBEBestBidAskEvent) {}, func(error) {})
	require.NoError(t, err)
	close(disconnect)
	close(stop)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream failed to stop")
	}
}

func TestSBEBestBidAskInvalidSubscription(t *testing.T) {
	isolateSBEEndpoints(t)
	handler := func(*WsSBEBestBidAskEvent) {}
	errHandler := func(error) {}
	for _, symbols := range [][]string{nil, {""}, {"BTCUSDT", " "}, {"BTCUSDT@trade/ethusdt"}, make([]string, 1025)} {
		_, _, err := WsCombinedSBEBestBidAskServe(symbols, "test-key", handler, errHandler)
		require.ErrorContains(t, err, "symbol")
	}
	_, _, err := WsSBEBestBidAskServe("BTCUSDT", " ", handler, errHandler)
	require.ErrorContains(t, err, "API key")
	_, _, err = WsSBEBestBidAskServe("BTCUSDT", "test-key", nil, errHandler)
	require.ErrorContains(t, err, "handler")
	_, _, err = WsSBEBestBidAskServe("BTCUSDT", "test-key", handler, nil)
	require.ErrorContains(t, err, "handler")
	UseDemo = true
	_, _, err = WsSBEBestBidAskServe("BTCUSDT", "test-key", handler, errHandler)
	require.ErrorContains(t, err, "demo")
}
