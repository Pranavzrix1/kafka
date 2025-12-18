/**
 * RAG Chatbot Frontend Application
 * Minimal implementation with optimal DSA practices
 */

class ChatApp {
    constructor() {
        // DOM elements - O(1) lookups using Map for performance
        this.elements = new Map([
            ['bubble', document.getElementById('chatBubble')],
            ['window', document.getElementById('chatWindow')],
            ['closeBtn', document.getElementById('closeChat')],
            ['uploadBtn', document.getElementById('uploadBtn')],
            ['pdfInput', document.getElementById('pdfInput')],
            ['uploadStatus', document.getElementById('uploadStatus')],
            ['messagesContainer', document.getElementById('messagesContainer')],
            ['messageInput', document.getElementById('messageInput')],
            ['sendBtn', document.getElementById('sendBtn')],
            ['connectionStatus', document.getElementById('connectionStatus')]
        ]);
        
        // Application state - O(1) access
        this.state = {
            isOpen: false,           // Chat window state
            isConnected: false,      // WebSocket connection state
            token: null,             // JWT authentication token
            sessionId: null,         // User session ID
            userId: null,            // User ID
            websocket: null,         // WebSocket connection
            messageQueue: [],        // Message queue for offline messages
            uploadInProgress: false, // Upload state flag
            pingInterval: null,      // Keep-alive ping interval
            awaitingResponse: false, // Waiting for query response
            responseTimeout: null    // Response timeout timer
        };
        
        // API endpoints configuration
        this.config = {
            baseUrl: 'http://localhost:8000',
            wsUrl: 'ws://localhost:8000'
        };
        
        console.log('🚀 ChatApp initialized');
        this.init();
    }
    
    /**
     * Initialize application - O(1) setup
     */
    init() {
        this.bindEvents();        // Bind DOM events
        this.authenticate();      // Get authentication token
        this.updateConnectionStatus('Connecting...');
    }
    
    /**
     * Bind DOM events - O(1) event binding
     */
    bindEvents() {
        // Chat bubble click - toggle window
        this.elements.get('bubble').addEventListener('click', () => {
            console.log('💬 Chat bubble clicked');
            this.toggleChat();
        });
        
        // Close button click - hide window
        this.elements.get('closeBtn').addEventListener('click', () => {
            console.log('❌ Close button clicked');
            this.hideChat();
        });
        
        // Upload button click - trigger file input
        this.elements.get('uploadBtn').addEventListener('click', () => {
            console.log('📄 Upload button clicked');
            this.elements.get('pdfInput').click();
        });
        
        // File input change - handle PDF upload
        this.elements.get('pdfInput').addEventListener('change', (e) => {
            const file = e.target.files[0]; // Get selected file
            if (file) {
                console.log('📁 File selected:', file.name);
                this.uploadPDF(file);
            }
        });
        
        // Send button click - send message
        this.elements.get('sendBtn').addEventListener('click', () => {
            console.log('📤 Send button clicked');
            this.sendMessage();
        });
        
        // Enter key press - send message
        this.elements.get('messageInput').addEventListener('keypress', (e) => {
            if (e.key === 'Enter' && !e.shiftKey) { // Enter without shift
                e.preventDefault();
                console.log('⌨️ Enter key pressed');
                this.sendMessage();
            }
        });
        
        // Click outside to close - O(1) event delegation
        document.addEventListener('click', (e) => {
            const chatWindow = this.elements.get('window');
            const chatBubble = this.elements.get('bubble');
            
            // Close if clicked outside chat elements
            if (this.state.isOpen && 
                !chatWindow.contains(e.target) && 
                !chatBubble.contains(e.target)) {
                console.log('🖱️ Clicked outside, closing chat');
                this.hideChat();
            }
        });
    }
    
    /**
     * Toggle chat window visibility - O(1) state change
     */
    toggleChat() {
        if (this.state.isOpen) {
            this.hideChat();
        } else {
            this.showChat();
        }
    }
    
    /**
     * Show chat window - O(1) DOM manipulation
     */
    showChat() {
        this.state.isOpen = true;
        this.elements.get('window').classList.remove('hidden');
        this.elements.get('messageInput').focus(); // Focus input
        console.log('👁️ Chat window shown');
    }
    
    /**
     * Hide chat window - O(1) DOM manipulation
     */
    hideChat() {
        this.state.isOpen = false;
        this.elements.get('window').classList.add('hidden');
        console.log('🙈 Chat window hidden');
    }
    
    /**
     * Authenticate user and get session token - O(1) API call
     */
    async authenticate() {
        try {
            console.log('🔐 Authenticating user...');
            
            const response = await fetch(`${this.config.baseUrl}/gateway/auth/guest`, {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' }
            });
            
            if (!response.ok) {
                throw new Error(`Authentication failed: ${response.status}`);
            }
            
            const data = await response.json();
            
            // Store authentication data - O(1) assignments
            this.state.token = data.token;
            this.state.sessionId = data.session_id;
            this.state.userId = data.user_id;
            
            console.log('✅ Authentication successful:', data.user_id);
            
            // Connect WebSocket after authentication
            this.connectWebSocket();
            
        } catch (error) {
            console.error('❌ Authentication failed:', error);
            this.updateConnectionStatus('Authentication failed', 'error');
        }
    }
    
    /**
     * Connect WebSocket for real-time messaging - O(1) connection setup
     */
    connectWebSocket() {
        try {
            console.log('🔌 Connecting WebSocket...');
            
            // Create WebSocket connection with authentication
            const wsUrl = `${this.config.wsUrl}/ws/chat/${this.state.sessionId}?token=${this.state.token}`;
            this.state.websocket = new WebSocket(wsUrl);
            
            // Connection opened - O(1) event handler
            this.state.websocket.onopen = () => {
                console.log('✅ WebSocket connected');
                this.state.isConnected = true;
                this.updateConnectionStatus('Connected', 'connected');
                this.enableInput(); // Enable message input
                this.processMessageQueue(); // Send queued messages
                this.startKeepAlive(); // Start keep-alive pings
            };
            
            // Message received - O(1) message processing
            this.state.websocket.onmessage = (event) => {
                const message = JSON.parse(event.data); // Parse JSON message
                console.log('📥 WebSocket message received:', message);
                this.handleWebSocketMessage(message);
            };
            
            // Connection closed - O(1) cleanup
            this.state.websocket.onclose = (event) => {
                console.log('🔌 WebSocket disconnected:', event.code, event.reason);
                this.state.isConnected = false;
                this.updateConnectionStatus('Disconnected', 'error');
                this.disableInput(); // Disable message input
                this.stopKeepAlive(); // Stop keep-alive pings
                
                // If authentication failed, refresh token
                if (event.code === 1008) { // Policy violation (auth failure)
                    console.log('🔐 Authentication failed, refreshing token...');
                    this.authenticate().then(() => {
                        this.connectWebSocket();
                    });
                } else if (this.state.awaitingResponse) {
                    // If waiting for response, reconnect immediately
                    console.log('🔄 Reconnecting immediately (awaiting response)...');
                    setTimeout(() => this.connectWebSocket(), 1000);
                } else {
                    // Attempt reconnection after 3 seconds
                    setTimeout(() => {
                        if (!this.state.isConnected) {
                            console.log('🔄 Attempting WebSocket reconnection...');
                            this.connectWebSocket();
                        }
                    }, 3000);
                }
            };
            
            // Connection error - O(1) error handling
            this.state.websocket.onerror = (error) => {
                console.error('❌ WebSocket error:', error);
                this.updateConnectionStatus('Connection error', 'error');
                
                // Try refreshing authentication on error
                console.log('🔄 Refreshing authentication due to error...');
                this.authenticate();
            };
            
        } catch (error) {
            console.error('❌ WebSocket connection failed:', error);
            this.updateConnectionStatus('Connection failed', 'error');
        }
    }
    
    /**
     * Handle WebSocket messages - O(1) message routing
     */
    handleWebSocketMessage(message) {
        const messageType = message.type; // Get message type
        
        // Route message based on type - O(1) switch
        console.log('messageType ss', messageType);
        switch (messageType) {
            case 'connection':
                console.log('🔗 Connection message:', message.message);
                break;
                
            case 'query_received':
                console.log('📨 Query received:', message.query_id);
                this.state.awaitingResponse = true;
                this.addMessage('Processing your question...', 'bot', true);
                this.startResponseTimeout();
                break;
                
            case 'response':
                console.log('💬 Response received:', message.answer);
                this.state.awaitingResponse = false;
                this.clearResponseTimeout();
                this.addMessage(message.answer, 'bot');
                break;
                
            case 'error':
                console.error('⚠️ Error message:', message.message);
                this.addMessage(`Error: ${message.message}`, 'bot');
                break;
                
            case 'pong':
                console.log('🏓 Pong received');
                break;
                
            default:
                console.log('❓ Unknown message type:', messageType);
        }
    }
    
    /**
     * Upload PDF file - O(1) file upload with progress
     */
    async uploadPDF(file) {
        // Prevent multiple uploads - O(1) state check
        if (this.state.uploadInProgress) {
            console.log('⏳ Upload already in progress');
            return;
        }
        
        try {
            this.state.uploadInProgress = true;
            this.updateUploadStatus('Uploading...', 'loading');
            
            console.log('📤 Uploading PDF:', file.name, file.size, 'bytes');
            
            // Create FormData for file upload - O(1) form creation
            const formData = new FormData();
            formData.append('file', file);
            
            // Upload file with authentication - O(1) API call
            const response = await fetch(`${this.config.baseUrl}/gateway/upload`, {
                method: 'POST',
                headers: {
                    'Authorization': `Bearer ${this.state.token}`
                },
                body: formData
            });
            
            if (!response.ok) {
                throw new Error(`Upload failed: ${response.status}`);
            }
            
            const result = await response.json();
            console.log('✅ Upload successful:', result);
            
            this.updateUploadStatus('✅ Upload successful!', 'success');
            this.addMessage(`📄 Uploaded: ${file.name}`, 'bot');
            this.addMessage('You can now ask questions about the document!', 'bot');
            
        } catch (error) {
            console.error('❌ Upload failed:', error);
            this.updateUploadStatus('❌ Upload failed', 'error');
            this.addMessage('Sorry, the upload failed. Please try again.', 'bot');
        } finally {
            this.state.uploadInProgress = false;
            // Clear file input - O(1) reset
            this.elements.get('pdfInput').value = '';
        }
    }
    
    /**
     * Send message via WebSocket - O(1) message send
     */
    sendMessage() {
        const input = this.elements.get('messageInput');
        const message = input.value.trim(); // Get trimmed message
        
        // Validate message - O(1) validation
        if (!message) {
            console.log('⚠️ Empty message, not sending');
            return;
        }
        
        console.log('📤 Sending message:', message);
        
        // Add user message to UI - O(1) DOM append
        this.addMessage(message, 'user');
        
        // Clear input - O(1) DOM update
        input.value = '';
        
        // Send via WebSocket or queue if disconnected
        const messageData = {
            type: 'query',
            question: message
        };
        
        if (this.state.isConnected && this.state.websocket) {
            // Send immediately - O(1) WebSocket send
            this.state.websocket.send(JSON.stringify(messageData));
            console.log('✅ Message sent via WebSocket');
        } else {
            // Queue for later - O(1) array push
            this.state.messageQueue.push(messageData);
            console.log('📦 Message queued (offline)');
            this.addMessage('Message queued. Connecting...', 'bot', true);
        }
    }
    
    /**
     * Process queued messages when connection restored - O(n) queue processing
     */
    processMessageQueue() {
        if (this.state.messageQueue.length === 0) {
            return; // No messages to process
        }
        
        console.log('📦 Processing message queue:', this.state.messageQueue.length, 'messages');
        
        // Send all queued messages - O(n) iteration
        while (this.state.messageQueue.length > 0) {
            const message = this.state.messageQueue.shift(); // O(1) dequeue
            this.state.websocket.send(JSON.stringify(message));
        }
        
        console.log('✅ Message queue processed');
    }
    
    /**
     * Add message to chat UI - O(1) DOM append
     */
    addMessage(content, sender, isTemporary = false) {
        console.log('sss content', content);
        const container = this.elements.get('messagesContainer');
        
        // Create message element - O(1) DOM creation
        const messageDiv = document.createElement('div');
        messageDiv.className = `message ${sender}-message`;
        if (isTemporary) messageDiv.classList.add('temporary');
        
        // Create message content - O(1) DOM creation
        const contentDiv = document.createElement('div');
        contentDiv.className = 'message-content';
        contentDiv.textContent = content;
        
        // Create timestamp - O(1) time formatting
        const timeDiv = document.createElement('div');
        timeDiv.className = 'message-time';
        timeDiv.textContent = new Date().toLocaleTimeString([], {
            hour: '2-digit',
            minute: '2-digit'
        });
        
        // Append elements - O(1) DOM operations
        messageDiv.appendChild(contentDiv);
        messageDiv.appendChild(timeDiv);
        container.appendChild(messageDiv);
        
        // Auto-scroll to bottom - O(1) scroll
        container.scrollTop = container.scrollHeight;
        
        console.log('💬 Message added:', sender, content.substring(0, 50));
        
        // Remove temporary messages after delay
        if (isTemporary) {
            setTimeout(() => {
                if (messageDiv.parentNode) {
                    messageDiv.remove(); // O(1) DOM removal
                }
            }, 5000);
        }
    }
    
    /**
     * Update connection status - O(1) status update
     */
    updateConnectionStatus(message, type = '') {
        const statusElement = this.elements.get('connectionStatus');
        statusElement.textContent = message; // Update text
        statusElement.className = `connection-status ${type}`; // Update class
        console.log('🔗 Connection status:', message);
    }
    
    /**
     * Update upload status - O(1) status update
     */
    updateUploadStatus(message, type = '') {
        const statusElement = this.elements.get('uploadStatus');
        statusElement.textContent = message; // Update text
        statusElement.className = `upload-status ${type}`; // Update class
        console.log('📤 Upload status:', message);
    }
    
    /**
     * Enable message input - O(1) DOM update
     */
    enableInput() {
        this.elements.get('messageInput').disabled = false;
        this.elements.get('sendBtn').disabled = false;
        console.log('⌨️ Input enabled');
    }
    
    /**
     * Disable message input - O(1) DOM update
     */
    disableInput() {
        this.elements.get('messageInput').disabled = true;
        this.elements.get('sendBtn').disabled = true;
        console.log('🚫 Input disabled');
    }
    
    /**
     * Start keep-alive ping to prevent connection timeout
     */
    startKeepAlive() {
        // Send ping every 30 seconds to keep connection alive
        this.state.pingInterval = setInterval(() => {
            if (this.state.isConnected && this.state.websocket) {
                this.state.websocket.send(JSON.stringify({ type: 'ping' }));
                console.log('🏓 Keep-alive ping sent');
            }
        }, 30000);
        console.log('❤️ Keep-alive started');
    }
    
    /**
     * Stop keep-alive ping
     */
    stopKeepAlive() {
        if (this.state.pingInterval) {
            clearInterval(this.state.pingInterval);
            this.state.pingInterval = null;
            console.log('🚫 Keep-alive stopped');
        }
    }
    
    /**
     * Start response timeout timer
     */
    startResponseTimeout() {
        this.clearResponseTimeout(); // Clear any existing timeout
        
        // Set 60 second timeout for response
        this.state.responseTimeout = setTimeout(() => {
            if (this.state.awaitingResponse) {
                console.log('⏰ Response timeout - still processing');
                this.addMessage('Your question is taking longer than usual to process. Please wait...', 'bot', true);
                
                // Extend timeout for another 60 seconds
                this.startResponseTimeout();
            }
        }, 60000);
    }
    
    /**
     * Clear response timeout timer
     */
    clearResponseTimeout() {
        if (this.state.responseTimeout) {
            clearTimeout(this.state.responseTimeout);
            this.state.responseTimeout = null;
        }
    }
}

// Initialize app when DOM is ready - O(1) initialization
document.addEventListener('DOMContentLoaded', () => {
    console.log('🌟 DOM loaded, initializing ChatApp');
    window.chatApp = new ChatApp(); // Global reference for debugging
});

// Handle page visibility changes for connection management
document.addEventListener('visibilitychange', () => {
    if (window.chatApp) {
        if (document.hidden) {
            console.log('👁️ Page hidden');
        } else {
            console.log('👁️ Page visible');
            // Reconnect if needed when page becomes visible
            if (!window.chatApp.state.isConnected) {
                window.chatApp.connectWebSocket();
            }
        }
    }
});