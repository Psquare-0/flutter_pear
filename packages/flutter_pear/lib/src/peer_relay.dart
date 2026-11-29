/// Configuration and status for flutter_pear's generic third-peer relay.
///
/// The relay is transport-level: it forwards opaque Noise-encrypted bytes and
/// knows nothing about the application payload. No central relay server or
/// configured relay key is involved.
library;

/// How [Pear.setPeerRelay] should configure third-peer relaying.
class PearPeerRelayOptions {
  /// Creates relay options.
  ///
  /// [enabled] turns third-peer relaying on or off. [hostWhenReachable]
  /// controls whether this peer hosts a relay when HyperDHT says it can be
  /// dialed directly.
  const PearPeerRelayOptions({
    this.enabled = true,
    this.hostWhenReachable = true,
  });

  /// Automatic relay capability. Reachable peers host; firewalled peers can
  /// use a discovered relay after a direct attempt fails.
  static const automatic = PearPeerRelayOptions();

  /// Turns third-peer relaying off. Existing direct connections are unaffected.
  static const off = PearPeerRelayOptions(enabled: false);

  /// Whether third-peer relaying is enabled at all.
  final bool enabled;

  /// Whether this peer should host a relay when it is reachable. Peers behind
  /// a firewall never host; they can still use another peer's relay.
  final bool hostWhenReachable;
}

/// Live status of the generic third-peer relay.
///
/// No secret is exposed. Relay public keys are discovered through the private
/// topic and are not needed by app code.
class PearPeerRelayStatus {
  /// Creates a relay status snapshot. App code normally receives this from
  /// [Pear.peerRelayStatus] or [Pear.setPeerRelay] rather than constructing it.
  const PearPeerRelayStatus({
    required this.enabled,
    required this.hosting,
    required this.firewalled,
    required this.knownRelays,
    required this.activeSessions,
    this.lastError,
  });

  /// Parses the status map emitted by the worklet.
  factory PearPeerRelayStatus.fromMap(Map<dynamic, dynamic> map) {
    bool flag(String key) => map[key] == true;
    int count(String key) {
      final value = map[key];
      return value is num ? value.toInt() : 0;
    }

    return PearPeerRelayStatus(
      enabled: flag('enabled'),
      hosting: flag('hosting'),
      firewalled: flag('firewalled'),
      knownRelays: count('knownRelays'),
      activeSessions: count('activeSessions'),
      lastError: map['lastError'] as String?,
    );
  }

  /// Whether third-peer relaying is enabled.
  final bool enabled;

  /// Whether this peer is currently hosting a relay for other peers.
  final bool hosting;

  /// HyperDHT's view of whether this peer can be dialed directly.
  final bool firewalled;

  /// Number of recently discovered relay public keys.
  final int knownRelays;

  /// Number of currently active relayed sessions hosted by this peer.
  final int activeSessions;

  /// Last relay setup error, if any. Never contains a secret key.
  final String? lastError;

  @override
  String toString() => 'PearPeerRelayStatus('
      'enabled: $enabled, hosting: $hosting, firewalled: $firewalled, '
      'knownRelays: $knownRelays, activeSessions: $activeSessions'
      '${lastError == null ? '' : ', lastError: $lastError'})';
}
