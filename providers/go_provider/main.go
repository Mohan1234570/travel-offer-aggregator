package main

import (
  "context"
  "encoding/json"
  "math/rand"
  "time"
  "github.com/segmentio/kafka-go"
)

func main() {
  r := kafka.NewReader(kafka.ReaderConfig{
    Brokers: []string{"kafka:9092"},
    Topic: "search-requests",
    GroupID: "go-provider",
  })

  w := kafka.NewWriter(kafka.WriterConfig{
    Brokers: []string{"kafka:9092"},
    Topic: "search-results",
  })

  for {
    m, _ := r.ReadMessage(context.Background())
    var e map[string]interface{}
    json.Unmarshal(m.Value, &e)
    offer := map[string]interface{}{
      "search_id": e["search_id"],
      "provider": "GoHotels",
      "price": rand.Intn(3000)+2500,
      "duration": rand.Intn(100)+90,
      "rating": 4.2,
    }
    b,_ := json.Marshal(offer)
    w.WriteMessages(context.Background(), kafka.Message{Value:b})
    time.Sleep(time.Second)
  }
}
