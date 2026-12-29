// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import 'dart:async';
import 'dart:convert';
import 'dart:developer';

import 'package:flutter/foundation.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

import 'content.dart';
import 'error.dart';
import 'live_api.dart';
import 'tool.dart';
import 'web_socket_connect_web.dart'
    if (dart.library.io) 'web_socket_connect_io.dart';

/// Returns the HTTP headers (App Check, Auth, etc.) for a new WebSocket
/// connection.
@internal
typedef LiveHeadersProvider = FutureOr<Map<String, String>> Function();

/// Opens a WebSocket connection to [uri] with the given [headers].
@internal
typedef LiveWebSocketConnector =
    WebSocketChannel Function(Uri uri, Map<String, String> headers);

/// Manages asynchronous communication with Gemini model over a WebSocket
/// connection.
class LiveSession {
  // ignore: public_member_api_docs
  LiveSession._(
    this._ws, {
    required this._uri,
    required this._headersProvider,
    required this._modelString,
    this._systemInstruction,
    this._tools,
    this._liveGenerationConfig,
    this._extraConfig = const {},
    this._useEphemeralToken = false,
    this._connector,
  }) : _messageController = StreamController<LiveServerResponse>.broadcast() {
    _listenToWebSocket();
  }

  /// Internal constructor for testing.
  @visibleForTesting
  factory LiveSession.forTesting(
    WebSocketChannel ws, {
    bool useEphemeralToken = false,
  }) {
    return LiveSession._(
      ws,
      uri: '',
      headersProvider: () => const {},
      modelString: '',
      useEphemeralToken: useEphemeralToken,
    );
  }

  /// Connects directly to the Gemini Live API with a constrained ephemeral token.
  ///
  /// Mint [token] on a trusted server with the model and session configuration
  /// locked into the token, including transcription settings. Wait for
  /// [LiveServerSetupComplete] on [receive] before sending audio.
  /// Only [model] is sent in the client setup. Never pass
  /// a long-lived API key. Both a bare model ID and `models/` resource are accepted.
  ///
  /// This connection does not use Firebase Auth or App Check. Verify them on the
  /// server before minting the token. Connection errors omit provider details
  /// because they can contain the token. To reconnect, mint a fresh token and
  /// call this method again; [resumeSession] is unavailable for these sessions.
  static Future<LiveSession> connectWithEphemeralToken({
    required String token,
    required String model,
  }) async {
    if (!token.startsWith('auth_tokens/') ||
        token.length == 'auth_tokens/'.length ||
        token.contains(RegExp(r'\s'))) {
      throw ArgumentError('Expected a Gemini Live ephemeral token.');
    }
    if (!RegExp(r'^(?:models/)?[a-zA-Z0-9][a-zA-Z0-9._-]*$').hasMatch(model)) {
      throw ArgumentError('Expected a Gemini Live model ID.');
    }
    final uri = Uri(
      scheme: 'wss',
      host: 'generativelanguage.googleapis.com',
      path:
          '/ws/google.ai.generativelanguage.v1beta.GenerativeService.'
          'BidiGenerateContentConstrained',
      queryParameters: {'access_token': token},
    );
    return create(
      uri: uri.toString(),
      headersProvider: () => const {},
      modelString: model.startsWith('models/') ? model : 'models/$model',
      useEphemeralToken: true,
    );
  }

  // Bound connection setup independently of server setup acknowledgement.
  static const _connectionTimeout = Duration(seconds: 10);

  // Cleanup must finish even when a peer or paused listener does not respond.
  static const _closeTimeout = Duration(seconds: 1);

  /// Establishes a connection to a live generation service.
  ///
  /// This function handles the WebSocket connection setup and returns an [LiveSession]
  /// object that can be used to communicate with the service.
  ///
  /// Returns a [Future] that resolves to an [LiveSession] object upon successful
  /// connection.
  ///
  /// [headersProvider] is invoked for every WebSocket connection, including
  /// each [resumeSession] call, so that short-lived credentials such as App
  /// Check (including limited-use) tokens and Firebase Auth ID tokens are
  /// fresh on every handshake.
  @internal
  static Future<LiveSession> create({
    required String uri,
    required LiveHeadersProvider headersProvider,
    required String modelString,
    Content? systemInstruction,
    List<Tool>? tools,
    SessionResumptionConfig? sessionResumption,
    LiveGenerationConfig? liveGenerationConfig,
    Map<String, Object?> extraConfig = const {},
    bool useEphemeralToken = false,
    @visibleForTesting LiveWebSocketConnector? connector,
  }) async {
    final WebSocketChannel ws;
    try {
      ws = await _performWebSocketSetup(
        uri: uri,
        headers: await headersProvider(),
        connector: connector,
        modelString: modelString,
        systemInstruction: systemInstruction,
        tools: tools,
        sessionResumption: sessionResumption,
        liveGenerationConfig: liveGenerationConfig,
        extraConfig: extraConfig,
      );
    } on Object {
      if (!useEphemeralToken) rethrow;
      throw LiveWebSocketClosedException('The Live API connection failed.');
    }
    return LiveSession._(
      ws,
      uri: useEphemeralToken ? '' : uri,
      headersProvider: headersProvider,
      modelString: modelString,
      systemInstruction: systemInstruction,
      tools: tools,
      liveGenerationConfig: liveGenerationConfig,
      extraConfig: extraConfig,
      connector: connector,
      useEphemeralToken: useEphemeralToken,
    );
  }

  // Persisted values for session resumption.
  final String _uri;
  final LiveHeadersProvider _headersProvider;
  final LiveWebSocketConnector? _connector;
  final bool _useEphemeralToken;
  final String _modelString;
  final Content? _systemInstruction;
  final List<Tool>? _tools;
  final LiveGenerationConfig? _liveGenerationConfig;
  final Map<String, Object?> _extraConfig;

  WebSocketChannel _ws;
  StreamController<LiveServerResponse> _messageController;
  late StreamSubscription _wsSubscription;

  static Future<WebSocketChannel> _performWebSocketSetup({
    required String uri,
    required Map<String, String> headers,
    required String modelString,
    required LiveWebSocketConnector? connector,
    Content? systemInstruction,
    List<Tool>? tools,
    SessionResumptionConfig? sessionResumption,
    LiveGenerationConfig? liveGenerationConfig,
    Map<String, Object?> extraConfig = const {},
  }) async {
    final setupJson = {
      'setup': {
        ...extraConfig,
        'model': modelString,
        if (systemInstruction != null)
          'system_instruction': systemInstruction.toJson(),
        if (tools != null) 'tools': tools.map((t) => t.toJson()).toList(),
        if (sessionResumption != null)
          'session_resumption': sessionResumption.toJson(),
        if (liveGenerationConfig != null) ...{
          'generation_config': liveGenerationConfig.toJson(),
          if (liveGenerationConfig.inputAudioTranscription != null)
            'input_audio_transcription': liveGenerationConfig
                .inputAudioTranscription!
                .toJson(),
          if (liveGenerationConfig.outputAudioTranscription != null)
            'output_audio_transcription': liveGenerationConfig
                .outputAudioTranscription!
                .toJson(),
          if (liveGenerationConfig.contextWindowCompression
              case final contextWindowCompression?)
            'contextWindowCompression': contextWindowCompression.toJson(),
          if (liveGenerationConfig.realtimeInputConfig
              case final realtimeInputConfig?)
            'realtime_input_config': realtimeInputConfig.toJson(),
        },
      },
    };

    final request = jsonEncode(setupJson);
    final ws = connector != null
        ? connector(Uri.parse(uri), headers)
        : await connectWebSocket(
            uri: Uri.parse(uri),
            headers: headers,
            timeout: _connectionTimeout,
          );
    try {
      if (connector != null) await ws.ready.timeout(_connectionTimeout);
      ws.sink.add(request);
      return ws;
    } on Object {
      try {
        // Preserve bounded cleanup if sending the setup message fails.
        await ws.sink.close().timeout(_closeTimeout);
      } on Object {
        // Preserve the setup failure when best-effort cleanup also fails.
      }
      rethrow;
    }
  }

  void _listenToWebSocket() {
    _wsSubscription = _ws.stream.listen(
      (message) {
        try {
          final String jsonString = message is String
              ? message
              : utf8.decode(message as List<int>);
          var response = json.decode(jsonString);

          if (!_messageController.isClosed) {
            _messageController.add(parseServerResponse(response));
          }
        } catch (e) {
          if (!_messageController.isClosed && _messageController.hasListener) {
            _messageController.addError(_connectionError(e));
          } else {
            log(
              'live_session: Dropped parse error because no listeners',
              error: _connectionError(e),
            );
          }
        }
      },
      onError: (error) {
        if (!_messageController.isClosed && _messageController.hasListener) {
          _messageController.addError(_connectionError(error));
        } else {
          log(
            'live_session: Dropped stream error because no listeners',
            error: _connectionError(error),
          );
        }
      },
      onDone: () {
        if (!_messageController.isClosed) {
          _messageController.close();
        }
      },
    );
  }

  /// Resumes an existing live session with the server.
  ///
  /// This closes the current WebSocket connection and establishes a new one using
  /// the same configuration (URI, headers, model, system instruction, tools, etc.)
  /// as the original session.
  ///
  /// [sessionResumption] (optional): The configuration for session resumption,
  /// such as the handle to the previous session state to restore.
  Future<void> resumeSession({
    SessionResumptionConfig? sessionResumption,
  }) async {
    if (_useEphemeralToken) {
      throw StateError('Mint a fresh ephemeral token to reconnect.');
    }
    try {
      await _wsSubscription.cancel().timeout(
        const Duration(seconds: 2),
        onTimeout: () {
          log(
            'live_session.resumeSession: WebSocket subscription cancel timed out.',
            error: TimeoutException('Cancel timed out'),
          );
        },
      );
      await _ws.sink.close().timeout(
        const Duration(seconds: 2),
        onTimeout: () {
          log(
            'live_session.resumeSession: WebSocket close timed out.',
            error: TimeoutException('Close timed out'),
          );
        },
      );

      // Re-fetch headers so App Check / Auth tokens are not reused from the
      // initial connection: they may have expired, and limited-use App Check
      // tokens are rejected on replay.
      _ws = await _performWebSocketSetup(
        uri: _uri,
        headers: await _headersProvider(),
        modelString: _modelString,
        connector: _connector,
        systemInstruction: _systemInstruction,
        tools: _tools,
        sessionResumption: sessionResumption,
        liveGenerationConfig: _liveGenerationConfig,
        extraConfig: _extraConfig,
      );
    } catch (e) {
      log('live_session.resumeSession: WebSocket setup failed', error: e);
      rethrow;
    }

    _listenToWebSocket();
  }

  /// Sends content to the server.
  ///
  /// [input] (optional): The content to send.
  /// [turnComplete] (optional): Indicates if the turn is complete. Defaults to false.
  Future<void> send({Content? input, bool turnComplete = false}) async {
    _checkWsStatus();
    var clientMessage = input != null
        ? LiveClientContent(turns: [input], turnComplete: turnComplete)
        : LiveClientContent(turnComplete: turnComplete);
    var clientJson = jsonEncode(clientMessage.toJson());
    _send(clientJson);
  }

  /// Sends tool responses for function calling to the server.
  ///
  /// [functionResponses] (optional): The list of function responses.
  Future<void> sendToolResponse(
    List<FunctionResponse>? functionResponses,
  ) async {
    final toolResponse = LiveClientToolResponse(
      functionResponses: functionResponses,
    );
    _checkWsStatus();
    var clientJson = jsonEncode(toolResponse.toJson());
    _send(clientJson);
  }

  /// Sends audio data to the server in realtime.
  ///
  /// Check https://ai.google.dev/api/live#bidigeneratecontentrealtimeinput for
  /// details about the realtime input usage.
  /// [audio]: The audio data to send.
  Future<void> sendAudioRealtime(InlineDataPart audio) async {
    _checkWsStatus();
    var clientMessage = LiveClientRealtimeInput.audio(audio);
    var clientJson = jsonEncode(clientMessage.toJson());
    _send(clientJson);
  }

  /// Sends video data to the server in realtime.
  ///
  /// Check https://ai.google.dev/api/live#bidigeneratecontentrealtimeinput for
  /// details about the realtime input usage.
  /// [video]: The video data to send.
  Future<void> sendVideoRealtime(InlineDataPart video) async {
    _checkWsStatus();
    var clientMessage = LiveClientRealtimeInput.video(video);
    var clientJson = jsonEncode(clientMessage.toJson());
    _send(clientJson);
  }

  /// Sends text data to the server in realtime.
  ///
  /// Check https://ai.google.dev/api/live#bidigeneratecontentrealtimeinput for
  /// details about the realtime input usage.
  /// [text]: The text data to send.
  Future<void> sendTextRealtime(String text) async {
    _checkWsStatus();
    var clientMessage = LiveClientRealtimeInput.text(text);
    var clientJson = jsonEncode(clientMessage.toJson());
    _send(clientJson);
  }

  /// Manually marks the start of user activity, using the realtime API.
  ///
  /// The start of user activity is effectively the start of a user's turn, but
  /// depending on the configuration defined in [RealtimeInputConfig], it may not
  /// be interpreted as an interruption. An example of the start of user activity
  /// could be the user speaking (not silence).
  ///
  /// Should be followed with a call to [sendStopActivityRealtime]; after all the
  /// data has been sent for the user's turn.
  ///
  /// Only required when automatic activity detection is disabled via [RealtimeInputConfig].
  Future<void> sendStartActivityRealtime() async {
    _checkWsStatus();
    var clientMessage = LiveClientRealtimeInput.activityStart();
    var clientJson = jsonEncode(clientMessage.toJson());
    _send(clientJson);
  }

  /// Manually marks the end of user activity, using the realtime API.
  ///
  /// The end of user activity is effectively the end of a user's turn, and
  /// signals that the model can start sending responses.
  ///
  /// Should follow after a previous call to [sendStartActivityRealtime].
  ///
  /// Only required when automatic activity detection is disabled via [RealtimeInputConfig].
  Future<void> sendStopActivityRealtime() async {
    _checkWsStatus();
    var clientMessage = LiveClientRealtimeInput.activityEnd();
    var clientJson = jsonEncode(clientMessage.toJson());
    _send(clientJson);
  }

  /// Signals that the current audio stream has ended.
  ///
  /// This should only be used when automatic activity detection is enabled.
  Future<void> sendAudioStreamEndRealtime() async {
    _checkWsStatus();
    var clientMessage = LiveClientRealtimeInput.audioStreamEnd();
    var clientJson = jsonEncode(clientMessage.toJson());
    _send(clientJson);
  }

  /// Receives server messages across turns until the connection closes.
  Stream<LiveServerResponse> receive() async* {
    _checkWsStatus();
    // Forward cancellation immediately even when the browser socket is idle.
    yield* _messageController.stream;
  }

  /// Closes the WebSocket connection.
  Future<void> close() async {
    await Future.wait([
      _closeResource(_wsSubscription.cancel, 'subscription'),
      _closeResource(_messageController.close, 'messages'),
      _closeResource(_ws.sink.close, 'socket'),
    ]);
  }

  Future<void> _closeResource(
    Future<void> Function() close,
    String resource,
  ) async {
    try {
      await close().timeout(_closeTimeout);
    } catch (e) {
      log(
        'live_session.close: $resource cleanup failed',
        error: _connectionError(e),
      );
    }
  }

  Object _connectionError(Object error) => _useEphemeralToken
      ? LiveWebSocketClosedException('The Live API connection failed.')
      : error;

  void _send(String message) {
    try {
      _ws.sink.add(message);
    } on Object {
      if (!_useEphemeralToken) rethrow;
      throw LiveWebSocketClosedException('The Live API connection failed.');
    }
  }

  void _checkWsStatus() {
    if (_ws.closeCode != null) {
      if (_useEphemeralToken) {
        throw LiveWebSocketClosedException('The Live API connection closed.');
      }
      var message =
          'WebSocket Closed, closeCode: ${_ws.closeCode}, closeReason: ${_ws.closeReason}';

      throw LiveWebSocketClosedException(message);
    }
  }
}
