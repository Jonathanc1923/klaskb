function whatsappApp(initialToday) {
    return {
        // --- Estado global ---
        today: initialToday,
        sessions: [],
        activeSessionId: null,
        activeTab: 'chat', // chat | auto_replies | contacts | remarketing
        mobileSidebarOpen: false,
        toasts: [],
        globalWs: null,
        sessionWs: null,
        globalWsPing: null,
        sessionWsPing: null,
        storage: null,
        cleaningStorage: false,

        // --- Modales de sesión y QR ---
        showNewSessionModal: false,
        newSessionName: '',
        newSessionAutoConnect: true,
        creatingSession: false,

        showQrModal: false,
        qrModalSessionId: null,
        qrModalDataUri: null,
        qrModalSeq: 0,
        qrModalUpdatedAt: null,
        qrModalStatus: null,
        qrRefreshing: false,
        qrPollTimer: null,

        // --- Chat en Vivo ---
        chats: [],
        chatSearch: '',
        selectedChatId: null,
        messages: [],
        loadingMessages: false,
        composerText: '',
        composerFile: null,
        sendingMessage: false,
        showNewChatModal: false,
        newChatPhone: '',
        newChatText: '',

        // --- Respuestas Automáticas ---
        rules: [],
        showRuleModal: false,
        editingRuleId: null,
        savingRule: false,
        ruleForm: {
            name: '',
            keywords: '',
            match_type: 'contains',
            response_text: '',
            is_active: true,
            priority: 0,
            delay_min_sec: 3,
            delay_max_sec: 8,
            existing_attachments: [],
            remove_attachment_ids: [],
            replace_all_attachments: false,
            new_files: [],
        },

        // --- Clientes por Día ---
        contactBasis: 'first_contact', // first_contact | any_activity
        contactDays: [],
        selectedContactDates: [],
        contactDateStart: '',
        contactDateEnd: '',
        contactSearch: '',
        contacts: [],
        loadingContacts: false,

        // --- Remarketing ---
        campaigns: [],
        rmForm: {
            name: '',
            date_filter_mode: 'single_day', // single_day | multiple_days | date_range
            date_basis: 'first_contact',
            single_date: initialToday,
            multiple_dates: [],
            date_range_start: initialToday,
            date_range_end: initialToday,
            message_text: '',
            delay_min_sec: 15,
            delay_max_sec: 45,
            auto_start: true,
            file: null,
        },
        rmPreviewCount: 0,
        rmPreviewSample: [],
        rmPreviewLoading: false,
        creatingCampaign: false,

        showLogsModal: false,
        logsCampaign: null,
        campaignLogs: [],

        // --- Computed ---
        get activeSession() {
            return this.sessions.find(s => s.id === this.activeSessionId) || null;
        },

        get qrModalSession() {
            return this.sessions.find(s => s.id === this.qrModalSessionId) || null;
        },

        get selectedChat() {
            return this.chats.find(c => c.id === this.selectedChatId) || null;
        },

        get totalUnreadInSession() {
            return this.chats.reduce((acc, c) => acc + (c.unread_count || 0), 0);
        },

        // --- Ciclo de vida ---
        async init() {
            this.bindMobileViewport();
            await Promise.all([this.fetchSessions(), this.fetchStorage()]);
            this.connectGlobalWs();

            setInterval(() => this.fetchStorage(), 60000);

            if (this.sessions.length > 0) {
                const saved = localStorage.getItem('wa_active_session_id');
                const found = this.sessions.find(s => s.id === saved);
                await this.selectSession(found ? found.id : this.sessions[0].id);
            }
        },

        async fetchStorage() {
            try {
                this.storage = await this.api('/api/system/storage');
            } catch (_) {}
        },

        async cleanupStorage(aggressive = true) {
            if (this.cleaningStorage) return;
            this.cleaningStorage = true;
            try {
                const res = await this.api(`/api/system/cleanup?aggressive=${aggressive}`, { method: 'POST' });
                if (res.storage) this.storage = res.storage;
                this.notify(`Limpieza completada: ${res.freed_mb} MB liberados (${res.deleted_files} archivos)`, 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.cleaningStorage = false;
            }
        },

        bindMobileViewport() {
            const updateHeight = () => {
                const h = window.visualViewport ? window.visualViewport.height : window.innerHeight;
                document.documentElement.style.setProperty('--app-height', `${Math.round(h)}px`);
                if (this.selectedChatId) {
                    this.$nextTick(() => this.scrollChatBottom());
                }
            };
            updateHeight();
            window.addEventListener('resize', updateHeight, { passive: true });
            if (window.visualViewport) {
                window.visualViewport.addEventListener('resize', updateHeight, { passive: true });
            }
        },

        // --- Notificaciones Toast ---
        notify(message, type = 'info') {
            const id = Date.now() + Math.random();
            this.toasts.push({ id, message, type });
            setTimeout(() => {
                this.toasts = this.toasts.filter(t => t.id !== id);
            }, 4200);
        },

        async api(url, options = {}) {
            const resp = await fetch(url, options);
            if (!resp.ok) {
                let msg = `Error HTTP ${resp.status}`;
                try {
                    const err = await resp.json();
                    msg = err.detail || msg;
                } catch (_) {}
                throw new Error(msg);
            }
            const ct = resp.headers.get('content-type') || '';
            if (ct.includes('application/json')) {
                return await resp.json();
            }
            return await resp.text();
        },

        // --- WebSockets ---
        _wsUrl(path) {
            const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
            return `${proto}//${window.location.host}${path}`;
        },

        connectGlobalWs() {
            if (this.globalWs) {
                try { this.globalWs.close(); } catch (_) {}
            }
            const ws = new WebSocket(this._wsUrl('/ws/sessions'));
            this.globalWs = ws;

            ws.onopen = () => {
                clearInterval(this.globalWsPing);
                this.globalWsPing = setInterval(() => {
                    if (ws.readyState === WebSocket.OPEN) ws.send('ping');
                }, 25000);
            };

            ws.onmessage = (ev) => {
                try {
                    const msg = JSON.parse(ev.data);
                    this.handleGlobalEvent(msg);
                } catch (_) {}
            };

            ws.onclose = () => {
                clearInterval(this.globalWsPing);
                setTimeout(() => this.connectGlobalWs(), 3000);
            };
        },

        connectSessionWs(sessionId) {
            if (this.sessionWs) {
                try { this.sessionWs.close(); } catch (_) {}
                this.sessionWs = null;
            }
            clearInterval(this.sessionWsPing);
            if (!sessionId) return;

            const ws = new WebSocket(this._wsUrl(`/ws/sessions/${sessionId}`));
            this.sessionWs = ws;

            ws.onopen = () => {
                this.sessionWsPing = setInterval(() => {
                    if (ws.readyState === WebSocket.OPEN) ws.send('ping');
                }, 25000);
            };

            ws.onmessage = (ev) => {
                try {
                    const msg = JSON.parse(ev.data);
                    if (msg.session_id && msg.session_id !== this.activeSessionId) return;
                    this.handleSessionEvent(msg);
                } catch (_) {}
            };

            ws.onclose = () => {
                clearInterval(this.sessionWsPing);
                if (this.activeSessionId === sessionId) {
                    setTimeout(() => {
                        if (this.activeSessionId === sessionId) {
                            this.connectSessionWs(sessionId);
                        }
                    }, 3000);
                }
            };
        },

        _syncSessionUpdate(data, event) {
            if (!data || !data.id) return;
            const idx = this.sessions.findIndex(s => s.id === data.id);
            if (idx !== -1) {
                this.sessions[idx] = { ...this.sessions[idx], ...data };
            } else {
                this.sessions.unshift(data);
            }

            if (this.showQrModal && this.qrModalSessionId === data.id) {
                this.qrModalStatus = data.status;
                if (data.qr_data_uri) {
                    this.qrModalDataUri = data.qr_data_uri;
                    if (data.qr_seq) this.qrModalSeq = data.qr_seq;
                    if (data.qr_updated_at) this.qrModalUpdatedAt = data.qr_updated_at;
                } else if (data.status !== 'qr_ready') {
                    this.qrModalDataUri = null;
                }
                if (data.status === 'connected') {
                    this.closeQrModal();
                    this.notify(`Sesión "${data.name || data.id}" conectada correctamente`, 'success');
                }
            }
        },

        handleGlobalEvent(msg) {
            const { event, data } = msg;
            if (event === 'session_created') {
                const idx = this.sessions.findIndex(s => s.id === data.id);
                if (idx === -1) this.sessions.unshift(data);
                else this.sessions[idx] = data;
            } else if (event === 'session_status' || event === 'session_qr') {
                this._syncSessionUpdate(data, event);
            } else if (event === 'session_deleted') {
                this.sessions = this.sessions.filter(s => s.id !== data.id);
                if (this.qrModalSessionId === data.id) {
                    this.closeQrModal();
                }
                if (this.activeSessionId === data.id) {
                    this.activeSessionId = null;
                    if (this.sessions.length > 0) {
                        this.selectSession(this.sessions[0].id);
                    }
                }
            }
        },

        handleSessionEvent(msg) {
            const { event, data } = msg;
            if (event === 'session_status' || event === 'session_qr') {
                this._syncSessionUpdate(data, event);
                return;
            }
            if (event === 'new_message') {
                const { message, contact } = data;
                // Actualizar o insertar contacto en la lista de chats y reordenar arriba
                const existingIdx = this.chats.findIndex(c => c.id === contact.id);
                if (existingIdx !== -1) {
                    this.chats.splice(existingIdx, 1);
                }
                // Si este chat está abierto actualmente, marcar como leído
                if (this.selectedChatId === contact.id && this.activeTab === 'chat') {
                    contact.unread_count = 0;
                    if (message.direction === 'inbound') {
                        fetch(`/api/sessions/${this.activeSessionId}/chats/${contact.id}/read`, { method: 'POST' }).catch(() => {});
                    }
                }
                this.chats.unshift(contact);

                // Mantener sincronizado el contador de Clientes por Día en tiempo real
                const cIdx = this.contacts.findIndex(c => c.id === contact.id);
                if (cIdx !== -1) {
                    this.contacts[cIdx] = { ...this.contacts[cIdx], ...contact };
                } else if (this.selectedContactDates.length === 0 && !this.contactDateStart && !this.contactDateEnd && !this.contactSearch.trim()) {
                    this.contacts.unshift(contact);
                }

                if (this.selectedChatId === contact.id) {
                    if (!this.messages.some(m => m.id === message.id)) {
                        this.messages.push(message);
                        this.$nextTick(() => this.scrollChatBottom());
                    }
                }
            } else if (event === 'contact_updated') {
                const idx = this.chats.findIndex(c => c.id === data.id);
                if (idx !== -1) {
                    this.chats[idx] = { ...this.chats[idx], ...data };
                }
            } else if (event === 'remarketing_progress') {
                const idx = this.campaigns.findIndex(c => c.id === data.id);
                if (idx !== -1) {
                    this.campaigns[idx] = data;
                } else {
                    this.campaigns.unshift(data);
                }
                if (this.showLogsModal && this.logsCampaign && this.logsCampaign.id === data.id) {
                    this.logsCampaign = data;
                    this.fetchCampaignLogs(data.id, true);
                }
            }
        },

        // --- Gestión de Sesiones ---
        async fetchSessions() {
            try {
                this.sessions = await this.api('/api/sessions');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async selectSession(sessionId) {
            this.activeSessionId = sessionId;
            localStorage.setItem('wa_active_session_id', sessionId);
            this.mobileSidebarOpen = false;
            this.selectedChatId = null;
            this.messages = [];
            this.chats = [];
            this.rules = [];
            this.contacts = [];
            this.contactDays = [];
            this.selectedContactDates = [];
            this.campaigns = [];

            this.connectSessionWs(sessionId);
            await Promise.all([
                this.fetchChats(),
                this.fetchRules(),
                this.fetchContactDays(),
                this.fetchContacts(),
                this.fetchCampaigns(),
            ]);
            this.previewRemarketing();
        },

        async createSession() {
            if (!this.newSessionName.trim()) {
                this.notify('Escribe un nombre para la sesión', 'error');
                return;
            }
            this.creatingSession = true;
            try {
                const created = await this.api('/api/sessions', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        name: this.newSessionName.trim(),
                        auto_connect: this.newSessionAutoConnect,
                    }),
                });
                this.showNewSessionModal = false;
                this.newSessionName = '';
                await this.fetchSessions();
                await this.selectSession(created.id);
                if (this.newSessionAutoConnect) {
                    this.openQrModal(created.id);
                }
                this.notify('Sesión creada exitosamente', 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.creatingSession = false;
            }
        },

        async openQrModal(sessionId) {
            this.closeQrModal();
            this.qrModalSessionId = sessionId;
            const sess = this.sessions.find(s => s.id === sessionId);
            this.qrModalDataUri = sess?.qr_data_uri || null;
            this.qrModalStatus = sess?.status || 'connecting';
            this.qrModalSeq = sess?.qr_seq || 0;
            this.qrModalUpdatedAt = sess?.qr_updated_at || null;
            this.showQrModal = true;

            await this.pollQrNow();
            // Polling de respaldo cada 2s mientras el modal está abierto (complementa WebSockets)
            this.qrPollTimer = setInterval(() => {
                if (this.showQrModal && this.qrModalSessionId === sessionId) {
                    this.pollQrNow();
                } else {
                    this.closeQrModal();
                }
            }, 2000);
        },

        closeQrModal() {
            this.showQrModal = false;
            if (this.qrPollTimer) {
                clearInterval(this.qrPollTimer);
                this.qrPollTimer = null;
            }
        },

        async pollQrNow() {
            if (!this.qrModalSessionId) return;
            const sid = this.qrModalSessionId;
            try {
                const data = await this.api(`/api/sessions/${sid}/qr?_t=${Date.now()}`, {
                    cache: 'no-store',
                });
                if (this.qrModalSessionId !== sid) return;

                this.qrModalStatus = data.status;
                if (data.qr_data_uri) {
                    this.qrModalDataUri = data.qr_data_uri;
                    this.qrModalSeq = data.qr_seq || this.qrModalSeq;
                    this.qrModalUpdatedAt = data.qr_updated_at || this.qrModalUpdatedAt;
                } else if (data.status !== 'qr_ready') {
                    this.qrModalDataUri = null;
                }

                const idx = this.sessions.findIndex(s => s.id === sid);
                if (idx !== -1) {
                    this.sessions[idx] = {
                        ...this.sessions[idx],
                        status: data.status,
                        phone_number: data.phone_number || this.sessions[idx].phone_number,
                        last_error: data.last_error,
                        qr_data_uri: data.qr_data_uri,
                        qr_seq: data.qr_seq,
                        qr_updated_at: data.qr_updated_at,
                    };
                }

                if (data.status === 'connected') {
                    const name = this.sessions[idx]?.name || sid;
                    this.closeQrModal();
                    this.notify(`Sesión "${name}" conectada correctamente`, 'success');
                }
            } catch (_) {}
        },

        async refreshQr() {
            if (!this.qrModalSessionId || this.qrRefreshing) return;
            this.qrRefreshing = true;
            this.qrModalDataUri = null;
            try {
                await this.api(`/api/sessions/${this.qrModalSessionId}/qr/refresh`, { method: 'POST' });
                this.notify('Generando un nuevo código QR...', 'info');
                setTimeout(() => this.pollQrNow(), 900);
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.qrRefreshing = false;
            }
        },

        async connectSession(sessionId) {
            try {
                await this.api(`/api/sessions/${sessionId}/connect`, { method: 'POST' });
                this.openQrModal(sessionId);
                this.notify('Conectando sesión...', 'info');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async forceNewQr(sessionId) {
            try {
                await this.api(`/api/sessions/${sessionId}/force-new-qr`, { method: 'POST' });
                this.openQrModal(sessionId);
                this.notify('Generando código QR nuevo (conservando chats y reglas)...', 'info');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async verifySession(sessionId) {
            try {
                const res = await this.api(`/api/sessions/${sessionId}/verify`, { method: 'POST' });
                this._syncSessionUpdate(res, 'session_status');
                if (res.status === 'connected') {
                    this.notify('Sesión verificada: conectada y activa en WhatsApp', 'success');
                } else {
                    this.openQrModal(sessionId);
                    this.notify('Sesión desconectada: regenerando conexión / QR...', 'info');
                }
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async pauseSession(sessionId) {
            try {
                await this.api(`/api/sessions/${sessionId}/pause`, { method: 'POST' });
                this.notify('Sesión pausada (credenciales conservadas)', 'info');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async resumeSession(sessionId) {
            try {
                await this.api(`/api/sessions/${sessionId}/resume`, { method: 'POST' });
                this.notify('Reanudando sesión sin volver a pedir QR...', 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async logoutSession(sessionId) {
            if (!confirm('¿Cerrar sesión en WhatsApp? Deberás escanear un nuevo QR para reconectar.')) return;
            try {
                await this.api(`/api/sessions/${sessionId}/logout`, { method: 'POST' });
                this.notify('Sesión cerrada en WhatsApp', 'info');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async toggleSessionAutoReply(session) {
            try {
                await this.api(`/api/sessions/${session.id}`, {
                    method: 'PATCH',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ auto_reply_enabled: !session.auto_reply_enabled }),
                });
                this.notify(
                    !session.auto_reply_enabled ? 'Respuestas automáticas activadas' : 'Respuestas automáticas pausadas',
                    'success'
                );
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async deleteSession(session) {
            if (!confirm(`¿Eliminar permanentemente la sesión "${session.name}" junto con TODOS sus chats, clientes, archivos y campañas?`)) {
                return;
            }
            try {
                await this.api(`/api/sessions/${session.id}`, { method: 'DELETE' });
                await Promise.all([this.fetchSessions(), this.fetchStorage()]);
                this.notify('Sesión y datos aislados eliminados', 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        // --- Chat en Vivo ---
        async fetchChats() {
            if (!this.activeSessionId) return;
            try {
                const params = new URLSearchParams();
                if (this.chatSearch.trim()) params.set('search', this.chatSearch.trim());
                const data = await this.api(`/api/sessions/${this.activeSessionId}/chats?${params}`);
                this.chats = data.chats || [];
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async openChat(contactId) {
            this.selectedChatId = contactId;
            this.loadingMessages = true;
            try {
                const data = await this.api(`/api/sessions/${this.activeSessionId}/chats/${contactId}/messages`);
                this.messages = data.messages || [];
                const idx = this.chats.findIndex(c => c.id === contactId);
                if (idx !== -1) this.chats[idx].unread_count = 0;
                this.$nextTick(() => this.scrollChatBottom());
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.loadingMessages = false;
            }
        },

        scrollChatBottom() {
            const box = document.getElementById('chat-messages-scroll');
            if (box) box.scrollTop = box.scrollHeight;
        },

        onComposerFileChange(ev) {
            this.composerFile = ev.target.files?.[0] || null;
        },

        clearComposerFile() {
            this.composerFile = null;
            const input = document.getElementById('chat-file-input');
            if (input) input.value = '';
        },

        async sendChatMessage() {
            if (!this.activeSessionId || !this.selectedChatId) return;
            if (!this.composerText.trim() && !this.composerFile) return;

            this.sendingMessage = true;
            try {
                const fd = new FormData();
                fd.append('text', this.composerText.trim());
                if (this.composerFile) {
                    fd.append('file', this.composerFile);
                }
                const sent = await this.api(
                    `/api/sessions/${this.activeSessionId}/chats/${this.selectedChatId}/send`,
                    { method: 'POST', body: fd }
                );
                if (!this.messages.some(m => m.id === sent.id)) {
                    this.messages.push(sent);
                }
                this.composerText = '';
                this.clearComposerFile();
                this.$nextTick(() => this.scrollChatBottom());
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.sendingMessage = false;
            }
        },

        async sendNewChat() {
            if (!this.activeSessionId || !this.newChatPhone.trim() || !this.newChatText.trim()) {
                this.notify('Completa número (con código país) y mensaje', 'error');
                return;
            }
            try {
                const fd = new FormData();
                fd.append('phone', this.newChatPhone.trim());
                fd.append('text', this.newChatText.trim());
                const msg = await this.api(`/api/sessions/${this.activeSessionId}/chats/send-new`, {
                    method: 'POST',
                    body: fd,
                });
                this.showNewChatModal = false;
                this.newChatPhone = '';
                this.newChatText = '';
                await this.fetchChats();
                if (msg.contact_id) {
                    await this.openChat(msg.contact_id);
                }
                this.notify('Mensaje enviado', 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        openContactInChat(contactId) {
            this.activeTab = 'chat';
            this.openChat(contactId);
        },

        // --- Respuestas Automáticas ---
        async fetchRules() {
            if (!this.activeSessionId) return;
            try {
                const data = await this.api(`/api/sessions/${this.activeSessionId}/auto-replies`);
                this.rules = data.rules || [];
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        openNewRuleModal() {
            this.editingRuleId = null;
            this.ruleForm = {
                name: '',
                keywords: '',
                match_type: 'contains',
                response_text: '',
                is_active: true,
                priority: 0,
                delay_min_sec: 3,
                delay_max_sec: 8,
                existing_attachments: [],
                remove_attachment_ids: [],
                replace_all_attachments: false,
                new_files: [],
            };
            this.showRuleModal = true;
            this.$nextTick(() => {
                const inp = document.getElementById('rule-files-input');
                if (inp) inp.value = '';
            });
        },

        openEditRuleModal(rule) {
            this.editingRuleId = rule.id;
            this.ruleForm = {
                name: rule.name,
                keywords: rule.keywords,
                match_type: rule.match_type,
                response_text: rule.response_text || '',
                is_active: rule.is_active,
                priority: rule.priority || 0,
                delay_min_sec: rule.delay_min_sec,
                delay_max_sec: rule.delay_max_sec,
                existing_attachments: [...(rule.attachments || [])],
                remove_attachment_ids: [],
                replace_all_attachments: false,
                new_files: [],
            };
            this.showRuleModal = true;
            this.$nextTick(() => {
                const inp = document.getElementById('rule-files-input');
                if (inp) inp.value = '';
            });
        },

        onRuleFilesChange(ev) {
            this.ruleForm.new_files = Array.from(ev.target.files || []);
        },

        markAttachmentRemoved(attId) {
            if (!this.ruleForm.remove_attachment_ids.includes(attId)) {
                this.ruleForm.remove_attachment_ids.push(attId);
            }
        },

        undoAttachmentRemoved(attId) {
            this.ruleForm.remove_attachment_ids = this.ruleForm.remove_attachment_ids.filter(id => id !== attId);
        },

        async saveRule() {
            if (!this.ruleForm.name.trim() || !this.ruleForm.keywords.trim()) {
                this.notify('Completa el nombre y las palabras clave', 'error');
                return;
            }
            this.savingRule = true;
            try {
                const fd = new FormData();
                fd.append('name', this.ruleForm.name.trim());
                fd.append('keywords', this.ruleForm.keywords.trim());
                fd.append('match_type', this.ruleForm.match_type);
                fd.append('response_text', this.ruleForm.response_text || '');
                fd.append('is_active', String(this.ruleForm.is_active));
                fd.append('priority', String(this.ruleForm.priority || 0));
                fd.append('delay_min_sec', String(this.ruleForm.delay_min_sec));
                fd.append('delay_max_sec', String(this.ruleForm.delay_max_sec));

                if (this.editingRuleId) {
                    fd.append('remove_attachment_ids', JSON.stringify(this.ruleForm.remove_attachment_ids));
                    fd.append('replace_all_attachments', String(this.ruleForm.replace_all_attachments));
                }
                for (const file of this.ruleForm.new_files) {
                    fd.append('files', file);
                }

                const url = this.editingRuleId
                    ? `/api/sessions/${this.activeSessionId}/auto-replies/${this.editingRuleId}`
                    : `/api/sessions/${this.activeSessionId}/auto-replies`;
                const method = this.editingRuleId ? 'PUT' : 'POST';

                await this.api(url, { method, body: fd });
                this.showRuleModal = false;
                await this.fetchRules();
                this.notify(this.editingRuleId ? 'Regla actualizada' : 'Regla creada', 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.savingRule = false;
            }
        },

        async toggleRule(rule) {
            try {
                const updated = await this.api(
                    `/api/sessions/${this.activeSessionId}/auto-replies/${rule.id}/toggle`,
                    { method: 'PATCH' }
                );
                const idx = this.rules.findIndex(r => r.id === rule.id);
                if (idx !== -1) this.rules[idx] = updated;
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async deleteRule(rule) {
            if (!confirm(`¿Eliminar la regla "${rule.name}" y sus archivos adjuntos?`)) return;
            try {
                await this.api(`/api/sessions/${this.activeSessionId}/auto-replies/${rule.id}`, {
                    method: 'DELETE',
                });
                this.rules = this.rules.filter(r => r.id !== rule.id);
                this.notify('Regla eliminada', 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        // --- Clientes por Día ---
        async fetchContactDays() {
            if (!this.activeSessionId) return;
            try {
                const data = await this.api(
                    `/api/sessions/${this.activeSessionId}/contacts/days?basis=${this.contactBasis}`
                );
                this.contactDays = data.days || [];
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async fetchContacts() {
            if (!this.activeSessionId) return;
            this.loadingContacts = true;
            try {
                const params = new URLSearchParams();
                params.set('basis', this.contactBasis);
                if (this.selectedContactDates.length > 0) {
                    params.set('dates', this.selectedContactDates.join(','));
                } else {
                    if (this.contactDateStart) params.set('date_start', this.contactDateStart);
                    if (this.contactDateEnd) params.set('date_end', this.contactDateEnd);
                }
                if (this.contactSearch.trim()) params.set('search', this.contactSearch.trim());

                const data = await this.api(`/api/sessions/${this.activeSessionId}/contacts?${params}`);
                this.contacts = data.contacts || [];
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.loadingContacts = false;
            }
        },

        toggleContactDay(dateStr) {
            if (this.selectedContactDates.includes(dateStr)) {
                this.selectedContactDates = this.selectedContactDates.filter(d => d !== dateStr);
            } else {
                this.selectedContactDates.push(dateStr);
            }
            this.contactDateStart = '';
            this.contactDateEnd = '';
            this.fetchContacts();
        },

        clearContactFilters() {
            this.selectedContactDates = [];
            this.contactDateStart = '';
            this.contactDateEnd = '';
            this.contactSearch = '';
            this.fetchContacts();
        },

        exportContactsCsv() {
            if (!this.activeSessionId) return;
            const params = new URLSearchParams();
            params.set('basis', this.contactBasis);
            if (this.selectedContactDates.length > 0) {
                params.set('dates', this.selectedContactDates.join(','));
            } else {
                if (this.contactDateStart) params.set('date_start', this.contactDateStart);
                if (this.contactDateEnd) params.set('date_end', this.contactDateEnd);
            }
            window.open(`/api/sessions/${this.activeSessionId}/contacts/export?${params}`, '_blank');
        },

        launchRemarketingFromSelectedDays() {
            if (this.selectedContactDates.length === 1) {
                this.rmForm.date_filter_mode = 'single_day';
                this.rmForm.single_date = this.selectedContactDates[0];
            } else if (this.selectedContactDates.length > 1) {
                this.rmForm.date_filter_mode = 'multiple_days';
                this.rmForm.multiple_dates = [...this.selectedContactDates];
            } else if (this.contactDateStart || this.contactDateEnd) {
                this.rmForm.date_filter_mode = 'date_range';
                this.rmForm.date_range_start = this.contactDateStart || this.today;
                this.rmForm.date_range_end = this.contactDateEnd || this.today;
            }
            this.rmForm.date_basis = this.contactBasis;
            this.activeTab = 'remarketing';
            this.previewRemarketing();
        },

        // --- Remarketing ---
        async fetchCampaigns() {
            if (!this.activeSessionId) return;
            try {
                const data = await this.api(`/api/sessions/${this.activeSessionId}/remarketing`);
                this.campaigns = data.campaigns || [];
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        toggleRmMultipleDate(dateStr) {
            if (this.rmForm.multiple_dates.includes(dateStr)) {
                this.rmForm.multiple_dates = this.rmForm.multiple_dates.filter(d => d !== dateStr);
            } else {
                this.rmForm.multiple_dates.push(dateStr);
            }
            this.previewRemarketing();
        },

        onRmFileChange(ev) {
            this.rmForm.file = ev.target.files?.[0] || null;
        },

        async previewRemarketing() {
            if (!this.activeSessionId) return;
            this.rmPreviewLoading = true;
            try {
                const targetDates =
                    this.rmForm.date_filter_mode === 'single_day'
                        ? (this.rmForm.single_date ? [this.rmForm.single_date] : [])
                        : this.rmForm.date_filter_mode === 'multiple_days'
                        ? this.rmForm.multiple_dates
                        : [];

                const data = await this.api(`/api/sessions/${this.activeSessionId}/remarketing/preview`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        date_filter_mode: this.rmForm.date_filter_mode,
                        date_basis: this.rmForm.date_basis,
                        target_dates: targetDates,
                        date_range_start: this.rmForm.date_range_start || null,
                        date_range_end: this.rmForm.date_range_end || null,
                    }),
                });
                this.rmPreviewCount = data.total || 0;
                this.rmPreviewSample = data.sample || [];
            } catch (_) {
                this.rmPreviewCount = 0;
            } finally {
                this.rmPreviewLoading = false;
            }
        },

        async createCampaign() {
            if (!this.activeSessionId) return;
            if (!this.rmForm.name.trim()) {
                this.notify('Ingresa un nombre para la campaña', 'error');
                return;
            }
            if (!this.rmForm.message_text.trim() && !this.rmForm.file) {
                this.notify('Ingresa un mensaje o adjunta un archivo multimedia', 'error');
                return;
            }
            if (this.rmPreviewCount === 0) {
                this.notify('No hay clientes captados en las fechas seleccionadas', 'error');
                return;
            }

            this.creatingCampaign = true;
            try {
                const targetDates =
                    this.rmForm.date_filter_mode === 'single_day'
                        ? [this.rmForm.single_date]
                        : this.rmForm.date_filter_mode === 'multiple_days'
                        ? this.rmForm.multiple_dates
                        : [];

                const fd = new FormData();
                fd.append('name', this.rmForm.name.trim());
                fd.append('date_filter_mode', this.rmForm.date_filter_mode);
                fd.append('date_basis', this.rmForm.date_basis);
                fd.append('target_dates', JSON.stringify(targetDates));
                if (this.rmForm.date_filter_mode === 'date_range') {
                    fd.append('date_range_start', this.rmForm.date_range_start || '');
                    fd.append('date_range_end', this.rmForm.date_range_end || '');
                }
                fd.append('message_text', this.rmForm.message_text || '');
                fd.append('delay_min_sec', String(this.rmForm.delay_min_sec));
                fd.append('delay_max_sec', String(this.rmForm.delay_max_sec));
                fd.append('auto_start', String(this.rmForm.auto_start));
                if (this.rmForm.file) {
                    fd.append('file', this.rmForm.file);
                }

                await this.api(`/api/sessions/${this.activeSessionId}/remarketing`, {
                    method: 'POST',
                    body: fd,
                });

                this.rmForm.name = '';
                this.rmForm.message_text = '';
                this.rmForm.file = null;
                const inp = document.getElementById('rm-file-input');
                if (inp) inp.value = '';

                await this.fetchCampaigns();
                this.notify('Campaña creada correctamente', 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            } finally {
                this.creatingCampaign = false;
            }
        },

        async campaignAction(campaignId, action) {
            try {
                const updated = await this.api(
                    `/api/sessions/${this.activeSessionId}/remarketing/${campaignId}/${action}`,
                    { method: 'POST' }
                );
                const idx = this.campaigns.findIndex(c => c.id === campaignId);
                if (idx !== -1) this.campaigns[idx] = updated;
                this.notify(`Campaña actualizada (${updated.status})`, 'success');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async deleteCampaign(campaign) {
            if (!confirm(`¿Eliminar la campaña "${campaign.name}" del historial?`)) return;
            try {
                await this.api(`/api/sessions/${this.activeSessionId}/remarketing/${campaign.id}`, {
                    method: 'DELETE',
                });
                this.campaigns = this.campaigns.filter(c => c.id !== campaign.id);
                this.notify('Campaña eliminada', 'info');
            } catch (e) {
                this.notify(e.message, 'error');
            }
        },

        async fetchCampaignLogs(campaignId, silent = false) {
            try {
                const data = await this.api(`/api/sessions/${this.activeSessionId}/remarketing/${campaignId}/logs`);
                this.logsCampaign = data.campaign;
                this.campaignLogs = data.logs || [];
                if (!silent) this.showLogsModal = true;
            } catch (e) {
                if (!silent) this.notify(e.message, 'error');
            }
        },

        // --- Helpers visuales ---
        statusBadgeClass(status) {
            const map = {
                connected: 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30',
                qr_ready: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
                connecting: 'bg-sky-500/15 text-sky-300 border-sky-500/30',
                paused: 'bg-slate-500/15 text-slate-300 border-slate-500/30',
                logged_out: 'bg-rose-500/15 text-rose-300 border-rose-500/30',
                error: 'bg-rose-500/15 text-rose-300 border-rose-500/30',
                disconnected: 'bg-orange-500/15 text-orange-300 border-orange-500/30',
                running: 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30',
                completed: 'bg-sky-500/15 text-sky-300 border-sky-500/30',
                pending: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
                cancelled: 'bg-slate-500/15 text-slate-400 border-slate-500/30',
                failed: 'bg-rose-500/15 text-rose-300 border-rose-500/30',
            };
            return map[status] || 'bg-slate-700 text-slate-300 border-slate-600';
        },

        statusDotClass(status) {
            const map = {
                connected: 'bg-emerald-400',
                qr_ready: 'bg-amber-400 animate-pulse',
                connecting: 'bg-sky-400 animate-pulse',
                paused: 'bg-slate-400',
                logged_out: 'bg-rose-500',
                error: 'bg-rose-500',
                disconnected: 'bg-orange-400',
            };
            return map[status] || 'bg-slate-500';
        },

        statusLabel(status) {
            const map = {
                connected: 'Conectada',
                qr_ready: 'Escanear QR',
                connecting: 'Conectando...',
                paused: 'Pausada',
                logged_out: 'Sesión cerrada',
                error: 'Error',
                disconnected: 'Desconectada',
                running: 'Enviando',
                completed: 'Completada',
                pending: 'Pendiente',
                cancelled: 'Cancelada',
                failed: 'Fallida',
            };
            return map[status] || status;
        },

        matchTypeLabel(mt) {
            return { contains: 'Contiene', exact: 'Exacta', starts_with: 'Empieza con' }[mt] || mt;
        },

        formatTime(iso) {
            if (!iso) return '';
            try {
                const d = new Date(iso);
                return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
            } catch (_) {
                return '';
            }
        },

        formatDateTime(iso) {
            if (!iso) return '—';
            try {
                const d = new Date(iso);
                return d.toLocaleString([], {
                    year: 'numeric',
                    month: '2-digit',
                    day: '2-digit',
                    hour: '2-digit',
                    minute: '2-digit',
                });
            } catch (_) {
                return iso;
            }
        },
    };
}
