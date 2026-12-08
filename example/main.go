package main

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/twharmon/ring"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

type Record struct {
	Latency time.Duration `json:"latency"`
}

func main() {
	db, err := ring.Open[Record]("ring.db", ring.Records(1<<20))
	check(err)
	defer db.Close()
	t := time.Now()
	count := 1 << 20
	for range count {
		check(db.Append(Record{Latency: time.Since(t)}))
	}
	fmt.Printf("inserted %d records @ %s/record\n", count, time.Since(t)/time.Duration(count))
	t = time.Now()
	records := make([]Record, 0, 3)
	for rec, err := range db.Scan(ring.WithLimit(3)) {
		check(err)
		records = append(records, rec)
	}
	fmt.Printf("retrieved last 3 records in %s\n", time.Since(t))
	b, err := json.MarshalIndent(records, "", "    ")
	check(err)
	fmt.Println(string(b))
}
