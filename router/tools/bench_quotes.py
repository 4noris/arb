"""CPU-only quote-cache microbenchmark. Not a network, order or production latency test."""
import json
import statistics
import time
from router.synthetic import SyntheticBook, SyntheticDefinition, PriceSource


def run(iterations=50000):
    d=SyntheticDefinition(name='BENCH',bid=PriceSource(provider='B',symbol='B'),ask=PriceSource(provider='A',symbol='A',field='ask'),subscribed=True).model_dump(mode='json')
    book=SyntheticBook(dict(revision=0,definitions=[d]));event=dict(type='price',feed='providerPrices',provider='B',symbol='B',bid='100',ask='101',source_time='unverified')
    timings=[];start=time.perf_counter()
    for i in range(iterations):
        event['source_time']=str(i)
        before=time.perf_counter_ns();book.ingest(event);timings.append(time.perf_counter_ns()-before)
    elapsed=time.perf_counter()-start;timings.sort()
    result=dict(iterations=iterations,events_per_second=round(iterations/elapsed),median_microseconds=round(statistics.median(timings)/1000,2),p99_microseconds=round(timings[int(iterations*.99)]/1000,2),cached_quotes=len(book.quotes),scope='in-process Python cache only; no network, MT5, browser, SQLite or execution')
    print(json.dumps(result,indent=2));return result

if __name__=='__main__':run()
