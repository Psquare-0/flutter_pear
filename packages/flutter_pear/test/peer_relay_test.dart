import 'package:flutter_pear/src/peer_relay.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  test('automatic options host only when reachable', () {
    const options = PearPeerRelayOptions.automatic;
    expect(options.enabled, isTrue);
    expect(options.hostWhenReachable, isTrue);
    expect(PearPeerRelayOptions.off.enabled, isFalse);
  });

  test('status parses the worklet payload without exposing secrets', () {
    final status = PearPeerRelayStatus.fromMap({
      'enabled': true,
      'hosting': false,
      'firewalled': true,
      'knownRelays': 2,
      'activeSessions': 3,
      'lastError': 'no relay helpers found',
    });

    expect(status.enabled, isTrue);
    expect(status.hosting, isFalse);
    expect(status.firewalled, isTrue);
    expect(status.knownRelays, 2);
    expect(status.activeSessions, 3);
    expect(status.lastError, 'no relay helpers found');
    expect(status.toString(), isNot(contains('publicKey')));
  });

  test('missing status fields default safely', () {
    final status = PearPeerRelayStatus.fromMap({});
    expect(status.enabled, isFalse);
    expect(status.hosting, isFalse);
    expect(status.firewalled, isFalse);
    expect(status.knownRelays, 0);
    expect(status.activeSessions, 0);
    expect(status.lastError, isNull);
  });
}
