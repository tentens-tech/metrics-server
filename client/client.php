<?php
// Example client of metrics-server: sends the events of metrics.json
// (newline-delimited JSON) to the Unix domain socket.
//
//   php client/client.php [socket-path]

$socket = $argv[1] ?? getenv('METRICS_SOCKET') ?: './metric-server.sock';
$metrics = file_get_contents(__DIR__ . '/metrics.json');

$fp = stream_socket_client("unix://" . $socket, $errno, $errstr, 30);
if (!$fp) {
    fwrite(STDERR, "$errstr ($errno)\n");
    exit(1);
}
fwrite($fp, $metrics);
fclose($fp);
