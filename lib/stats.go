package lib

import (
	"fmt"
	"io"
	"time"

	"github.com/vbauerster/mpb/v8/decor"
)

func Start() int64 {
	return time.Now().UnixMilli()
}

// FinalStat writes aggregate transfer statistics to w.
func FinalStat(w io.Writer, TotalAmount uint64, startTime int64) {
	currentTime := time.Now().UnixMilli()
	timeDiff := float64(currentTime-startTime) / 1000.0
	totalAmountInMiB := float64(TotalAmount) / 1048576.0
	averageSpeed := 0.0
	if timeDiff > 0 {
		averageSpeed = totalAmountInMiB / timeDiff
	}

	fmt.Fprintf(w, "\nStats:\n")
	fmt.Fprintf(w, "Time Taken: %.2f seconds\n", timeDiff)
	fmt.Fprintf(w, "Total Amount Transferred: % .2f \n", decor.SizeB1024(TotalAmount))
	fmt.Fprintf(w, "Average Speed: %.2f MiB/s\n", averageSpeed)
}
