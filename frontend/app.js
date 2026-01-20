const startBtn = document.getElementById('startBtn');
const stopBtn = document.getElementById('stopBtn');
const localVideo = document.getElementById('localVideo');
const remoteVideo = document.getElementById('remoteVideo');
const logContent = document.getElementById('logContent');
const roleSelect = document.getElementById('role');
const roomIdInput = document.getElementById('roomId');

let localStream;
let peerConnection;
let socket;
let recognition;
let synthesis;
let isRecognizing = false;

const config = {
      iceServers: [{ urls: 'stun:stun.l.google.com:19302' }]
};

function log(message) {
      const entry = document.createElement('div');
      entry.className = 'log-entry';
      entry.textContent = `[${new Date().toLocaleTimeString()}] ${message}`;
      logContent.prepend(entry);
      console.log(message);
}

startBtn.onclick = async () => {
      startBtn.disabled = true;
      stopBtn.disabled = false;
      const role = roleSelect.value;
      const roomId = roomIdInput.value;

      try {
            // Initialize WebSocket
            const wsProtocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
            const wsUrl = `${wsProtocol}//${window.location.host}/ws`;
            log(`Connecting to Signaling Server at ${wsUrl}...`);
            socket = new WebSocket(wsUrl);

            socket.onopen = async () => {
                  log('Connected to Signaling Server');

                  if (role === 'streamer') {
                        await setupLocalMedia();
                  }

                  socket.send(JSON.stringify({ type: 'join', roomId, role }));

                  // Optimistic Offer: Initiate immediately if Streamer
                  if (role === 'streamer') {
                        log('Sending optimistic offer...');
                        await initiateConnection();
                        startASR();
                  }
            };

            socket.onmessage = async (event) => {
                  const msg = JSON.parse(event.data);
                  handleSignalingMessage(msg);
            };

            socket.onerror = (e) => log(`WebSocket Error: ${e}`);

      } catch (e) {
            log(`Error: ${e.message}`);
            stopBtn.click();
      }
};

stopBtn.onclick = () => {
      startBtn.disabled = false;
      stopBtn.disabled = true;
      if (localStream) {
            localStream.getTracks().forEach(track => track.stop());
            localVideo.srcObject = null;
      }
      if (peerConnection) {
            peerConnection.close();
            peerConnection = null;
      }
      if (socket) {
            socket.close();
      }
      stopASR();
      log('Stopped');
};

async function setupLocalMedia() {
      try {
            localStream = await navigator.mediaDevices.getUserMedia({ video: true, audio: true });
            localVideo.srcObject = localStream;
            log('Local Media captured');
      } catch (e) {
            log(`Media Error: ${e.message}`);
            alert(`Media Error: ${e.message}. Please ensure you are using HTTPS or localhost.`);
      }
}

async function initiateConnection() {
      log('Initiating connection...');
      createPeerConnection();
      if (localStream) {
            localStream.getTracks().forEach(track => peerConnection.addTrack(track, localStream));
      }

      const offer = await peerConnection.createOffer();
      await peerConnection.setLocalDescription(offer);
      sendSignal({ type: 'offer', sdp: offer.sdp });
}

function startASR() {
      if (!('webkitSpeechRecognition' in window)) {
            log('Web Speech API not supported in this browser.');
            return;
      }

      recognition = new webkitSpeechRecognition();
      recognition.continuous = true;
      recognition.interimResults = false;
      recognition.lang = 'ru-RU'; // Russian

      recognition.onstart = () => {
            isRecognizing = true;
            log('ASR Started (Russian)');
      };

      recognition.onerror = (event) => {
            log(`ASR Error: ${event.error}`);
      };

      recognition.onend = () => {
            isRecognizing = false;
            if (!startBtn.disabled) {
                  // recognition.start(); 
            }
      };

      recognition.onresult = async (event) => {
            for (let i = event.resultIndex; i < event.results.length; ++i) {
                  if (event.results[i].isFinal) {
                        const transcript = event.results[i][0].transcript;
                        log(`Ru: ${transcript}`);
                        await translateAndSpeak(transcript);
                  }
            }
      };

      recognition.start();
}

function stopASR() {
      if (recognition && isRecognizing) {
            recognition.stop();
      }
}

async function translateAndSpeak(text) {
      try {
            const res = await fetch('/api/translate', {
                  method: 'POST',
                  headers: { 'Content-Type': 'application/json' },
                  body: JSON.stringify({ message: text })
            });

            const data = await res.json();
            const translated = data.reply;
            log(`Zh: ${translated}`);
            speak(translated, 'zh-CN');
      } catch (e) {
            log(`Translation Error: ${e.message}`);
      }
}

function speak(text, lang) {
      const utterance = new SpeechSynthesisUtterance(text);
      utterance.lang = lang;
      window.speechSynthesis.speak(utterance);
}

function createPeerConnection() {
      if (peerConnection) peerConnection.close();
      peerConnection = new RTCPeerConnection(config);

      peerConnection.onicecandidate = (event) => {
            if (event.candidate) {
                  sendSignal({ type: 'candidate', candidate: event.candidate });
            }
      };

      peerConnection.ontrack = (event) => {
            log('Remote track received');
            remoteVideo.srcObject = event.streams[0];
      };

      peerConnection.onconnectionstatechange = () => {
            log(`Connection State: ${peerConnection.connectionState}`);
      };
}

async function handleSignalingMessage(msg) {
      if (msg.type === 'joined') {
            log(`Peer joined: ${msg.message}`);
            // If we are streamer, and a viewer joins, we send an offer (Restart)
            if (roleSelect.value === 'streamer') {
                  log('Peer joined, restarting connection...');
                  // We can just call initiateConnection again to renegotiate (Offer again)
                  await initiateConnection();
            }
      } else if (msg.type === 'offer') {
            if (roleSelect.value === 'viewer') {
                  log('Received Offer');
                  createPeerConnection();
                  await peerConnection.setRemoteDescription(new RTCSessionDescription({ type: 'offer', sdp: msg.sdp }));

                  const answer = await peerConnection.createAnswer();
                  await peerConnection.setLocalDescription(answer);
                  sendSignal({ type: 'answer', sdp: answer.sdp });
            }
      } else if (msg.type === 'answer') {
            log('Received Answer');
            await peerConnection.setRemoteDescription(new RTCSessionDescription({ type: 'answer', sdp: msg.sdp }));

      } else if (msg.type === 'candidate') {
            if (peerConnection) {
                  await peerConnection.addIceCandidate(new RTCIceCandidate(msg.candidate));
            }
      }
}

function sendSignal(data) {
      if (socket && socket.readyState === WebSocket.OPEN) {
            socket.send(JSON.stringify(data));
      }
}
