# kafka

A client for Apache Kafka for [Strada](https://github.com/strada-lang/strada-lang): a producer that writes each record once, and a consumer that reads alone or shares the work in a group.
Written in Strada, without librdkafka. It needs zlib, and OpenSSL for TLS and for SCRAM-SHA-512.

```bash
pacco add kafka
```

```strada
use lib "pacco_modules";
use Kafka::Lite;

func main() int {
    my $kafka = Kafka::Lite->new(brokers => "localhost:9092");
    $kafka->create_topic("readme-orders", partitions => 3);

    my $p = $kafka->producer();
    $p->send("readme-orders", "3 lamps", key => "customer 7");
    $p->send("readme-orders", "1 chair", key => "customer 7");
    $p->flush();                          # throws if Kafka did not take them

    my $c = $kafka->consumer(group => "readme-billing", topics => ["readme-orders"], offset_reset => "earliest");
    foreach my $r ($c->poll(20)) { say($r->{"offset"} . " " . $r->{"key"} . ": " . $r->{"value"}); }
    $c->close();

    $kafka->delete_topic("readme-orders");
    return 0;
}
```

The comments at the top of `lib/Kafka/Lite.strada`, `Lite/Producer.strada` and `Lite/Consumer.strada` are the reference (`stradadoc FILE`).

## What it does

- Producer: `acks=all` with Kafka's numbering against doubles, order by key (the same partitions as the Java client), gzip.
- Consumer: groups with the strategies range and roundrobin, together with other clients; commits by itself or by you; reads gzip, snappy and lz4; leaves out what a transaction did not commit.
- Login with PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512; TLS.
- Topics: list, create, delete, offsets by time.

## What it does not do

- Write in transactions; read or write zstd (a clear error); schema registry; OAuth and Kerberos.
- Work in the background: call `poll()` more often than `session_timeout` (45 seconds), or the group gives the partitions to others.
- Speak to Kafka before 2.2.

## Tested against

Kafka 4.1 and 2.2: one broker, and with 4.1 three, one of which was killed while a program wrote. Records were exchanged in both directions with librdkafka (Python's confluent-kafka), and read from
Kafka's own console producer; a group was shared with librdkafka. Versions between, and services such as Confluent Cloud, MSK or Redpanda were not tried.
The tests in `t/server.strada` need a broker. They make and delete topics that begin with `strada-test-`:

```bash
KAFKA_TEST_BROKERS=localhost:9092 pacco check
```
