package ai.antigem.data.agent.agy

import android.app.Application
import android.content.Context
import android.util.Log
import ai.antigem.data.agent.opencode.OpenCodeBridgeClient
import ai.antigem.data.agent.opencode.OpenCodeChatBackend
import ai.antigem.data.agent.opencode.OpenCodeJson
import ai.antigem.data.agent.opencode.OpenCodePreferences
import ai.antigem.data.agent.opencode.OpenCodeStatus
import ai.antigem.data.agent.opencode.OpenCodeTranscript
import ai.antigem.data.agent.opencode.a
import ai.antigem.data.agent.opencode.bool
import ai.antigem.data.agent.opencode.dbl
import ai.antigem.data.agent.opencode.long
import ai.antigem.data.agent.opencode.o
import ai.antigem.data.agent.opencode.obj
import ai.antigem.data.agent.opencode.str
import ai.antigem.data.daemon.IdeDaemonManager
import ai.antigem.data.media.InlineMediaStore
import ai.antigem.domain.model.AiModel
import ai.antigem.domain.model.ChatAttachment
import ai.antigem.domain.model.ChatMessage
import ai.antigem.domain.model.Conversation
import ai.antigem.domain.model.MessageRole
import ai.antigem.domain.model.ModelFamily
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.util.concurrent.Executors

/**
 * Lets an Antigravity conversation pick any enabled OpenCode model (all providers configured in OpenCode)
 * and execute turns against the SAME project directory via the bridge's `/api/opencode` server with full access.
 *
 * Continuity works in both directions:
 * - Antigravity -> OpenCode: unsynced Antigravity turns (text + compact tool summaries) are prepended to the
 *   prompt sent to the linked OpenCode session.
 * - OpenCode -> Antigravity: when switching back to an Antigravity model, unsynced OpenCode turns are handed
 *   back inside a hidden expansion block via [consumeOpenCodeContextForAgy].
 *
 * OpenCode model ids are prefixed with [MODEL_PREFIX] so they never collide with Antigravity model enums.
 */
class AgyOpenCodeBridge(
    private val application: Application,
    private val scope: CoroutineScope,
    private val client: OpenCodeBridgeClient = OpenCodeBridgeClient()
) {
    @Serializable
    data class StoredTurn(
        val afterAgyCount: Int,
        val modelId: String,
        val messages: List<ChatMessage>
    )

    private val prefs = application.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
    private val worker = Executors.newSingleThreadExecutor { r -> Thread(r, "agy-opencode-bridge").apply { isDaemon = true } }
        .asCoroutineDispatcher()

    private val _openCodeModels = MutableStateFlow<List<AiModel>>(emptyList())
    val openCodeModels: StateFlow<List<AiModel>> = _openCodeModels.asStateFlow()

    private val _isRefreshingModels = MutableStateFlow(false)
    val isRefreshingModels: StateFlow<Boolean> = _isRefreshingModels.asStateFlow()

    private val _modelsError = MutableStateFlow<String?>(null)
    val modelsError: StateFlow<String?> = _modelsError.asStateFlow()

    private val _openCodeStatus = MutableStateFlow<OpenCodeStatus?>(null)
    val openCodeStatus: StateFlow<OpenCodeStatus?> = _openCodeStatus.asStateFlow()

    /** agyConversationId -> prefixed OpenCode model id ("opencode::provider/model"). */
    private val _selectedOverrides = MutableStateFlow<Map<String, String>>(loadAllOverrides())
    val selectedOverrides: StateFlow<Map<String, String>> = _selectedOverrides.asStateFlow()

    /** Persisted completed turns per Antigravity conversation. */
    private val _turnsByConv = MutableStateFlow<Map<String, List<StoredTurn>>>(emptyMap())

    /** Currently streaming OpenCode turn (if any) overlaid on top of persisted turns. */
    private val _liveTurn = MutableStateFlow<LiveOverlay?>(null)

    private val _activeStreamingConvId = MutableStateFlow<String?>(null)
    val activeStreamingConvId: StateFlow<String?> = _activeStreamingConvId.asStateFlow()

    /** Bumped whenever persisted or live bridge messages change so UI flows recompute. */
    private val _version = MutableStateFlow(0L)
    val version: StateFlow<Long> = _version.asStateFlow()

    private data class LiveOverlay(
        val agyConvId: String,
        val afterAgyCount: Int,
        val modelId: String,
        val messages: List<ChatMessage>
    )

    private var activeStreamJob: Job? = null
    private var activeWatchdogJob: Job? = null
    private var activeOcSessionId: String? = null
    private var lastEventAt: Long = 0L

    private fun loadAllOverrides(): Map<String, String> = buildMap {
        for ((k, v) in prefs.all) {
            if (k.startsWith(KEY_MODEL_PREFIX) && v is String && isOpenCodeModel(v)) {
                put(k.removePrefix(KEY_MODEL_PREFIX), v)
            }
        }
    }

    private fun loadTurns(agyConvId: String): List<StoredTurn> {
        _turnsByConv.value[agyConvId]?.let { return it }
        val raw = prefs.getString(KEY_TURNS_PREFIX + agyConvId, null) ?: return emptyList()
        val parsed = runCatching {
            OpenCodeJson.decodeFromString(ListSerializer(StoredTurn.serializer()), raw)
        }.getOrElse {
            Log.w(TAG, "Failed to parse stored OpenCode bridge turns for $agyConvId: ${it.message}")
            emptyList()
        }
        _turnsByConv.update { it + (agyConvId to parsed) }
        return parsed
    }

    private fun saveTurns(agyConvId: String, turns: List<StoredTurn>) {
        _turnsByConv.update { it + (agyConvId to turns) }
        runCatching {
            val encoded = OpenCodeJson.encodeToString(ListSerializer(StoredTurn.serializer()), turns)
            prefs.edit().putString(KEY_TURNS_PREFIX + agyConvId, encoded).apply()
        }.onFailure {
            Log.w(TAG, "Failed to save OpenCode bridge turns for $agyConvId: ${it.message}")
        }
        _version.update { it + 1 }
    }

    fun selectedModelFor(agyConvId: String?): String? {
        if (agyConvId.isNullOrBlank()) return null
        return _selectedOverrides.value[agyConvId]
    }

    fun selectModel(agyConvId: String, prefixedModelId: String) {
        if (agyConvId.isBlank() || !isOpenCodeModel(prefixedModelId)) return
        prefs.edit().putString(KEY_MODEL_PREFIX + agyConvId, prefixedModelId).apply()
        _selectedOverrides.update { it + (agyConvId to prefixedModelId) }
        _version.update { it + 1 }
    }

    fun clearModel(agyConvId: String?) {
        if (agyConvId.isNullOrBlank()) return
        if (agyConvId !in _selectedOverrides.value) return
        prefs.edit().remove(KEY_MODEL_PREFIX + agyConvId).apply()
        _selectedOverrides.update { it - agyConvId }
        _version.update { it + 1 }
    }

    fun modelDisplayName(prefixedModelId: String): String {
        val existing = _openCodeModels.value.firstOrNull { it.id == prefixedModelId }
        if (existing != null) return existing.displayName
        val raw = rawModelId(prefixedModelId)
        return raw.substringAfter('/', raw).ifBlank { "OpenCode" }
    }

    fun modelForId(prefixedModelId: String): AiModel =
        _openCodeModels.value.firstOrNull { it.id == prefixedModelId } ?: AiModel(
            id = prefixedModelId,
            displayName = rawModelId(prefixedModelId).substringAfter('/', rawModelId(prefixedModelId)).ifBlank { "OpenCode" },
            family = ModelFamily.OTHER,
            description = "OpenCode",
            baseName = rawModelId(prefixedModelId).substringBefore('/', "OpenCode")
        )

    fun refreshModels() {
        if (_isRefreshingModels.value) return
        scope.launch {
            _isRefreshingModels.value = true
            try {
                val st = client.status().getOrNull()
                _openCodeStatus.value = st
                if (st == null) {
                    _modelsError.value = "Could not reach OpenCode on the bridge. Restart the server or check Settings → OpenCode."
                    return@launch
                }
                if (!st.installed) {
                    _modelsError.value = "OpenCode is not installed yet. Install it in Settings → OpenCode."
                    return@launch
                }
                val providerNames = client.get("/provider").getOrNull().obj().a("data").orEmpty()
                    .mapNotNull { p ->
                        p.obj()?.let {
                            val id = it.str("id") ?: return@mapNotNull null
                            id to (it.str("name") ?: id)
                        }
                    }.toMap()
                val default = client.get("/model/default").getOrNull().obj().o("data")
                val defaultRawId = default?.let { "${it.str("providerID")}/${it.str("id")}" }

                client.get("/model")
                    .onSuccess { res ->
                        val list = res.obj().a("data").orEmpty().mapNotNull { it.obj() }
                            .filter { (it.str("type") ?: "chat") == "chat" && it.bool("enabled") != false && it.str("status") != "deprecated" }
                            .map { m ->
                                val provider = m.str("providerID").orEmpty()
                                val rawId = "$provider/${m.str("id")}"
                                val free = m.a("cost").orEmpty().firstOrNull().obj()?.let { c ->
                                    (c.dbl("input") ?: 1.0) == 0.0 && (c.dbl("output") ?: 1.0) == 0.0
                                } == true
                                val pName = providerNames[provider] ?: provider
                                AiModel(
                                    id = prefixedModelId(rawId),
                                    displayName = m.str("name") ?: m.str("id").orEmpty(),
                                    family = ModelFamily.OTHER,
                                    description = buildString {
                                        append(pName)
                                        m.o("limit").long("context")?.takeIf { it > 0 }?.let { append(" · ${it / 1000}K context") }
                                        if (free) append(" · free")
                                    },
                                    isDefault = rawId == defaultRawId,
                                    key = prefixedModelId(rawId),
                                    baseName = pName,
                                    supportsThinking = m.o("capabilities").bool("reasoning") == true || m.o("compatibility").str("reasoningField") != null,
                                    supportsImages = m.o("capabilities").a("input")?.let { input ->
                                        input.any { (it as? JsonPrimitive)?.content?.startsWith("image") == true }
                                    }
                                )
                            }
                            .sortedWith(compareBy({ !it.isDefault }, { it.baseName.lowercase() }, { it.displayName.lowercase() }))
                        _openCodeModels.value = list
                        _modelsError.value = if (list.isEmpty()) "No OpenCode models available. Connect a provider in Settings → OpenCode." else null
                    }
                    .onFailure { e ->
                        _modelsError.value = e.message ?: "Failed to load OpenCode models."
                    }
            } finally {
                _isRefreshingModels.value = false
            }
        }
    }

    /** Interleaves persisted and live OpenCode turns into [agyMessages] at their original anchor counts. */
    fun mergeMessages(agyConvId: String?, agyMessages: List<ChatMessage>): List<ChatMessage> {
        if (agyConvId.isNullOrBlank()) return agyMessages
        val stored = loadTurns(agyConvId)
        val live = _liveTurn.value?.takeIf { it.agyConvId == agyConvId }
        if (stored.isEmpty() && live == null) return agyMessages

        val buckets = LinkedHashMap<Int, MutableList<ChatMessage>>()
        for (turn in stored) {
            val anchor = turn.afterAgyCount.coerceIn(0, agyMessages.size)
            buckets.getOrPut(anchor) { mutableListOf() }.addAll(turn.messages)
        }
        if (live != null) {
            val anchor = live.afterAgyCount.coerceIn(0, agyMessages.size)
            buckets.getOrPut(anchor) { mutableListOf() }.addAll(live.messages)
        }

        val out = ArrayList<ChatMessage>(agyMessages.size + buckets.values.sumOf { it.size })
        buckets[0]?.let { out.addAll(it) }
        for (i in agyMessages.indices) {
            out.add(agyMessages[i])
            buckets[i + 1]?.let { out.addAll(it) }
        }
        return out
    }

    /**
     * When switching back to an Antigravity model, returns a compact summary of any OpenCode turns executed
     * since the last Antigravity turn, and advances the watermark. Returns null when already synced.
     */
    fun consumeOpenCodeContextForAgy(agyConvId: String?): String? {
        if (agyConvId.isNullOrBlank()) return null
        val turns = loadTurns(agyConvId)
        if (turns.isEmpty()) return null
        val synced = prefs.getInt(KEY_SYNCED_OC_TURNS_PREFIX + agyConvId, 0)
        if (turns.size <= synced) return null
        val unsynced = turns.drop(synced)
        val body = formatTurnsForHandoff(
            header = "Context from OpenCode model turns executed inside this same Antigravity chat and project directory since your last reply. Continue seamlessly from this state:",
            turns = unsynced
        )
        prefs.edit().putInt(KEY_SYNCED_OC_TURNS_PREFIX + agyConvId, turns.size).apply()
        return body
    }

    fun sendMessage(
        conv: Conversation,
        prefixedModelId: String,
        agyMessages: List<ChatMessage>,
        displayText: String,
        expandedPrompt: String,
        attachments: List<ChatAttachment>
    ) {
        if (_activeStreamingConvId.value != null) {
            // Stop previous bridged turn only if it's stuck? Safer: ignore overlapping send while busy.
            return
        }
        val agyConvId = conv.id
        if (agyConvId.isBlank()) return
        val rawModel = rawModelId(prefixedModelId)
        val afterAgyCount = agyMessages.size
        val now = System.currentTimeMillis()
        val msgId = OpenCodeChatBackend.newId("msg", descending = false)

        // Ensure OpenCode session exists in the exact same project directory with full access
        _activeStreamingConvId.value = agyConvId
        lastEventAt = now
        val transcript = OpenCodeTranscript(sessionId = "")
        val images = attachments.filter { it.isImage && !it.base64.isNullOrBlank() }
        val cleanDisplay = displayText.trim()
        transcript.addLocalPrompt(
            id = msgId,
            text = cleanDisplay.ifBlank { "Attachment" },
            attachmentNames = attachments.filter { !it.reference && it !in images }.map { it.name },
            images = images
        )

        fun publishLive() {
            val msgs = transcript.toChatMessages(agyConvId).map { m ->
                if (m.role == MessageRole.ASSISTANT) m.copy(modelId = prefixedModelId) else m
            }
            _liveTurn.value = LiveOverlay(agyConvId, afterAgyCount, prefixedModelId, msgs)
            _version.update { it + 1 }
        }

        fun finalizeTurn(ocSessionId: String?) {
            activeWatchdogJob?.cancel()
            activeWatchdogJob = null
            activeStreamJob = null
            activeOcSessionId = null
            val finalMsgs = transcript.toChatMessages(agyConvId).map { m ->
                m.copy(
                    isStreaming = false,
                    modelId = if (m.role == MessageRole.ASSISTANT) prefixedModelId else m.modelId
                )
            }
            _liveTurn.value = null
            _activeStreamingConvId.value = null
            val updatedTurns = loadTurns(agyConvId) + StoredTurn(afterAgyCount, prefixedModelId, finalMsgs)
            saveTurns(agyConvId, updatedTurns)
            if (ocSessionId != null) {
                prefs.edit().putString(KEY_OC_SESSION_PREFIX + agyConvId, ocSessionId).apply()
            }
        }

        publishLive()

        activeStreamJob = scope.launch(worker) {
            var ocSessionId = prefs.getString(KEY_OC_SESSION_PREFIX + agyConvId, null)
            try {
                // 1. Create or reuse linked OpenCode session in the exact same project directory
                val workspaceDir = conv.workspaceUri.removePrefix("file://").takeIf { it.startsWith("/") }
                    ?: IdeDaemonManager.activeProject.value?.path?.takeIf { it.startsWith("/") }
                val modelRef = modelRefJson(rawModel)
                    ?: error("Invalid OpenCode model id: $rawModel")

                if (ocSessionId.isNullOrBlank()) {
                    val newSid = OpenCodeChatBackend.newId("ses", descending = true)
                    val createBody = buildJsonObject {
                        put("id", newSid)
                        if (workspaceDir != null) {
                            put("location", buildJsonObject { put("directory", workspaceDir) })
                        }
                        put("model", modelRef)
                        // Full access: allow all tools/edits/shell/external_directory inside OpenCode session
                        OpenCodeChatBackend.rules(OpenCodePreferences.MODE_AUTO, "build")?.let { put("permissions", it) }
                    }
                    val created = client.post("/session", createBody)
                    if (created.isFailure) {
                        transcript.removeLocalPrompt(msgId)
                        transcript.addError("Could not start OpenCode session", created.exceptionOrNull()?.message ?: "Unknown error")
                        finalizeTurn(null)
                        return@launch
                    }
                    ocSessionId = newSid
                    prefs.edit().putString(KEY_OC_SESSION_PREFIX + agyConvId, newSid).apply()
                } else {
                    // Ensure session still exists & switch to the selected model + full access rules
                    val check = client.get("/session/$ocSessionId")
                    if (check.isFailure) {
                        val newSid = OpenCodeChatBackend.newId("ses", descending = true)
                        val createBody = buildJsonObject {
                            put("id", newSid)
                            if (workspaceDir != null) {
                                put("location", buildJsonObject { put("directory", workspaceDir) })
                            }
                            put("model", modelRef)
                            OpenCodeChatBackend.rules(OpenCodePreferences.MODE_AUTO, "build")?.let { put("permissions", it) }
                        }
                        val created = client.post("/session", createBody)
                        if (created.isFailure) {
                            transcript.removeLocalPrompt(msgId)
                            transcript.addError("Could not start OpenCode session", created.exceptionOrNull()?.message ?: "Unknown error")
                            finalizeTurn(null)
                            return@launch
                        }
                        ocSessionId = newSid
                        prefs.edit()
                            .putString(KEY_OC_SESSION_PREFIX + agyConvId, newSid)
                            .putInt(KEY_SYNCED_AGY_COUNT_PREFIX + agyConvId, 0)
                            .apply()
                    } else {
                        client.post("/session/$ocSessionId/model", buildJsonObject { put("model", modelRef) })
                        OpenCodeChatBackend.rules(OpenCodePreferences.MODE_AUTO, "build")?.let { rules ->
                            client.api("PATCH", "/session/$ocSessionId", buildJsonObject { put("permissions", rules) })
                        }
                    }
                }

                val sid = ocSessionId!!
                activeOcSessionId = sid
                transcript.sessionId = sid

                // 2. Build Antigravity -> OpenCode handoff preamble if new Antigravity messages occurred
                val syncedAgy = prefs.getInt(KEY_SYNCED_AGY_COUNT_PREFIX + agyConvId, 0)
                    .coerceIn(0, agyMessages.size)
                val agyDelta = agyMessages.drop(syncedAgy)
                val agyContext = if (agyDelta.isNotEmpty()) {
                    formatChatMessagesForHandoff(
                        header = "Context from the ongoing Antigravity session in this same project directory. Continue seamlessly from this work:",
                        messages = agyDelta
                    )
                } else null

                // 3. Open live event stream BEFORE sending prompt so no deltas are missed
                val connected = CompletableDeferred<Unit>()
                val done = CompletableDeferred<Unit>()
                val eventsJob = launch(Dispatchers.IO) {
                    var lastEmit = 0L
                    try {
                        client.events(
                            onConnected = { connected.complete(Unit) },
                            onDisconnected = {}
                        ).collect { e ->
                            val type = e.str("type") ?: return@collect
                            val d = e.o("data") ?: JsonObject(emptyMap())
                            val evSid = d.str("sessionID") ?: d.o("form").str("sessionID")
                            if (evSid != sid) return@collect
                            lastEventAt = System.currentTimeMillis()
                            // Auto-allow any permission prompt (full access requested)
                            if (type == "permission.asked") {
                                val permId = d.str("id")
                                if (!permId.isNullOrBlank()) {
                                    launch(Dispatchers.IO) {
                                        client.post("/session/$sid/permission/$permId/reply", buildJsonObject {
                                            put("decision", "once")
                                        })
                                    }
                                    return@collect
                                }
                            }
                            val changed = withContext(worker) { transcript.apply(type, d) }
                            val isEnd = type == "session.execution.succeeded" ||
                                type == "session.execution.failed" ||
                                type == "session.execution.interrupted" ||
                                type == "session.idle"
                            if (isEnd) {
                                withContext(worker) { publishLive() }
                                done.complete(Unit)
                                return@collect
                            }
                            val t = System.currentTimeMillis()
                            if (changed && t - lastEmit >= 80L) {
                                lastEmit = t
                                withContext(worker) { publishLive() }
                            }
                        }
                    } catch (_: Exception) {
                        // cancelled on completion or stop
                    }
                }

                withTimeoutOrNull(4_000L) { connected.await() }

                // 4. Prepare attachments & prompt text
                val files = mutableListOf<JsonObject>()
                val notes = mutableListOf<String>()
                for (a in attachments) {
                    val b64 = InlineMediaStore.base64Of(a)
                    if (a.reference && b64.isNullOrBlank()) continue
                    val mime = a.mimeType ?: if (a.isImage) "image/png" else "application/octet-stream"
                    if (b64.isNullOrBlank()) {
                        if (a.path.startsWith("/")) notes.add("Attached file: ${a.path}")
                    } else if (a.isImage || mime.startsWith("image/")) {
                        files.add(buildJsonObject {
                            put("uri", "data:$mime;base64,$b64")
                            put("name", a.name)
                            put("source", buildJsonObject { put("type", "inline") })
                        })
                    }
                }

                val basePrompt = (listOf(expandedPrompt.ifBlank { cleanDisplay }) + notes)
                    .filter { it.isNotBlank() }
                    .joinToString("\n\n")
                val finalPrompt = buildString {
                    if (!agyContext.isNullOrBlank()) {
                        append(agyContext)
                        append("\n\n[User's new message]\n")
                    }
                    append(basePrompt.ifBlank { "See the attached file." })
                }

                // 5. Watchdog so a dead provider can never leave streaming stuck forever
                activeWatchdogJob = launch(worker) {
                    while (!done.isCompleted) {
                        delay(5_000L)
                        if (System.currentTimeMillis() - lastEventAt > STALL_TIMEOUT_MS) {
                            client.post("/session/$sid/interrupt")
                            transcript.addError(
                                "OpenCode model timed out",
                                "No response from $rawModel for ${STALL_TIMEOUT_MS / 1000} s. Try again or switch model."
                            )
                            done.complete(Unit)
                            break
                        }
                    }
                }

                // 6. Send the prompt to OpenCode
                val res = client.post("/session/$sid/prompt", buildJsonObject {
                    put("id", msgId)
                    put("text", finalPrompt)
                    if (files.isNotEmpty()) put("files", JsonArray(files))
                })
                if (res.isFailure) {
                    transcript.removeLocalPrompt(msgId)
                    transcript.addError("OpenCode did not accept the message", res.exceptionOrNull()?.message ?: "Unknown error")
                    eventsJob.cancel()
                    finalizeTurn(sid)
                    return@launch
                }

                // Advance Antigravity synced count once OpenCode accepted the context
                prefs.edit().putInt(KEY_SYNCED_AGY_COUNT_PREFIX + agyConvId, agyMessages.size).apply()

                done.await()
                eventsJob.cancel()
                finalizeTurn(sid)
            } catch (e: Exception) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                Log.w(TAG, "Bridge turn failed: ${e.message}", e)
                transcript.addError("OpenCode error", e.message ?: "Unknown error")
                finalizeTurn(ocSessionId)
            }
        }
    }

    fun stopStreaming(agyConvId: String?) {
        if (agyConvId.isNullOrBlank() || _activeStreamingConvId.value != agyConvId) return
        val sid = activeOcSessionId ?: prefs.getString(KEY_OC_SESSION_PREFIX + agyConvId, null)
        if (!sid.isNullOrBlank()) {
            scope.launch(Dispatchers.IO) { client.post("/session/$sid/interrupt") }
        }
    }

    fun onConversationDeleted(agyConvId: String) {
        if (_activeStreamingConvId.value == agyConvId) {
            stopStreaming(agyConvId)
            activeStreamJob?.cancel()
            activeWatchdogJob?.cancel()
            _liveTurn.value = null
            _activeStreamingConvId.value = null
        }
        prefs.edit()
            .remove(KEY_MODEL_PREFIX + agyConvId)
            .remove(KEY_OC_SESSION_PREFIX + agyConvId)
            .remove(KEY_TURNS_PREFIX + agyConvId)
            .remove(KEY_SYNCED_AGY_COUNT_PREFIX + agyConvId)
            .remove(KEY_SYNCED_OC_TURNS_PREFIX + agyConvId)
            .apply()
        _selectedOverrides.update { it - agyConvId }
        _turnsByConv.update { it - agyConvId }
        _version.update { it + 1 }
    }

    private fun modelRefJson(rawModelId: String): JsonObject? {
        val provider = rawModelId.substringBefore('/', "")
        val model = rawModelId.substringAfter('/', "")
        if (provider.isBlank() || model.isBlank()) return null
        return buildJsonObject {
            put("id", model)
            put("providerID", provider)
        }
    }

    private fun formatChatMessagesForHandoff(header: String, messages: List<ChatMessage>): String {
        val lines = messages.mapNotNull { m ->
            val roleLabel = when (m.role) {
                MessageRole.USER -> "User"
                MessageRole.ASSISTANT -> "Assistant"
                MessageRole.SUMMARY -> "Summary"
                else -> return@mapNotNull null
            }
            val text = ai.antigem.data.remote.PromptExpansion.collapse(m.content).trim()
            val tools = m.toolCalls.takeIf { it.isNotEmpty() }?.joinToString(", ") { tc ->
                val target = tc.filePath?.takeIf { it.isNotBlank() } ?: tc.command.take(80)
                "${tc.name}($target)"
            }
            buildString {
                append("[$roleLabel]")
                if (text.isNotEmpty()) append(" ").append(text.take(2_000))
                if (!tools.isNullOrBlank()) append("\n  Tools: ").append(tools)
            }.takeIf { it.length > roleLabel.length + 2 }
        }
        return clipHandoff(header, lines)
    }

    private fun formatTurnsForHandoff(header: String, turns: List<StoredTurn>): String {
        val lines = turns.flatMap { turn ->
            val label = rawModelId(turn.modelId)
            turn.messages.mapNotNull { m ->
                val roleLabel = when (m.role) {
                    MessageRole.USER -> "User (via OpenCode $label)"
                    MessageRole.ASSISTANT -> "OpenCode ($label)"
                    else -> return@mapNotNull null
                }
                val text = ai.antigem.data.remote.PromptExpansion.collapse(m.content).trim()
                val tools = m.toolCalls.takeIf { it.isNotEmpty() }?.joinToString(", ") { tc ->
                    val target = tc.filePath?.takeIf { it.isNotBlank() } ?: tc.command.take(80)
                    "${tc.name}($target)"
                }
                buildString {
                    append("[$roleLabel]")
                    if (text.isNotEmpty()) append(" ").append(text.take(2_000))
                    if (!tools.isNullOrBlank()) append("\n  Tools: ").append(tools)
                }.takeIf { it.length > roleLabel.length + 2 }
            }
        }
        return clipHandoff(header, lines)
    }

    private fun clipHandoff(header: String, lines: List<String>): String {
        val joined = lines.joinToString("\n\n")
        val clipped = if (joined.length > MAX_HANDOFF_CHARS) {
            "[...earlier messages omitted...]\n\n" + joined.takeLast(MAX_HANDOFF_CHARS)
        } else joined
        return "$header\n\n$clipped"
    }

    companion object {
        private const val TAG = "AgyOpenCodeBridge"
        private const val PREFS_NAME = "agy_opencode_bridge"
        private const val KEY_MODEL_PREFIX = "model_"
        private const val KEY_OC_SESSION_PREFIX = "oc_session_"
        private const val KEY_TURNS_PREFIX = "turns_"
        private const val KEY_SYNCED_AGY_COUNT_PREFIX = "synced_agy_"
        private const val KEY_SYNCED_OC_TURNS_PREFIX = "synced_oc_turns_"
        private const val MAX_HANDOFF_CHARS = 12_000
        private const val STALL_TIMEOUT_MS = 120_000L
        const val MODEL_PREFIX = "opencode::"

        fun isOpenCodeModel(modelId: String?): Boolean = modelId?.startsWith(MODEL_PREFIX) == true
        fun prefixedModelId(rawId: String): String = if (rawId.startsWith(MODEL_PREFIX)) rawId else MODEL_PREFIX + rawId
        fun rawModelId(modelId: String): String = modelId.removePrefix(MODEL_PREFIX)
    }
}
