// @ts-ignore
import { connect } from "cloudflare:sockets";

// Konfigurasi dasar
let userID = "e09374c5-6ff4-446d-984d-7a6937ae8226";
const proxyIPs = ["PROXY:PORT DISINI"];

// IP dan Port yang disederhanakan
const IPs = {
  http: ['www.visa.com', 'cis.visa.com', 'africa.visa.com'],
  https: ['usa.visa.com', 'myanmar.visa.com', 'www.visa.com.tw']
};

const ports = {
  http: ['80', '8080', '2052'],
  https: ['443', '8443', '2053']
};

let proxyIP = proxyIPs[0].split(':')[0];
let proxyPort = proxyIPs[0].split(':')[1] || '443';

if (!isValidUUID(userID)) {
  throw new Error("UUID is not valid");
}

export default {
  async fetch(request, env, ctx) {
    try {
      // Update konfigurasi dari environment
      userID = env.uuid || userID;
      if (env.proxyip) {
        [proxyIP, proxyPort = '443'] = env.proxyip.split(':');
      }

      console.log('ProxyIP:', proxyIP, 'ProxyPort:', proxyPort);

      const upgradeHeader = request.headers.get("Upgrade");
      const url = new URL(request.url);

      if (!upgradeHeader || upgradeHeader !== "websocket") {
        return handleHttpRequest(url, request.headers.get("Host"));
      } else {
        // Handle dynamic proxy IP from URL
        if (url.pathname.includes('/pyip=')) {
          const tmpIP = url.pathname.split("=")[1];
          if (isValidIP(tmpIP)) {
            [proxyIP, proxyPort = '443'] = tmpIP.split(':');
          }
        }
        return await handleWebSocketRequest(request);
      }
    } catch (err) {
      console.error('Main error:', err);
      return new Response(err.toString());
    }
  },
};

function isValidUUID(uuid) {
  const uuidRegex = /^[0-9a-f]{8}-[0-9a-f]{4}-[4][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
  return uuidRegex.test(uuid);
}

function isValidIP(ip) {
  return /^[\s\S]*$/.test(ip);
}

function handleHttpRequest(url, hostName) {
  switch (url.pathname) {
    case `/${userID}`:
      return new Response(getVlessConfig(userID, hostName), {
        status: 200,
        headers: { "Content-Type": "text/html;charset=utf-8" }
      });
    case `/${userID}/sub`:
      return new Response(getSubscription(userID, hostName), {
        status: 200,
        headers: { "Content-Type": "text/plain;charset=utf-8" }
      });
    default:
      return new Response(JSON.stringify({
        message: "Cloudflare Workers Vless Proxy",
        uuid: userID,
        config: `https://${hostName}/${userID}`,
        subscription: `https://${hostName}/${userID}/sub`
      }, null, 2), {
        status: 200,
        headers: { "Content-Type": "application/json;charset=utf-8" }
      });
  }
}

async function handleWebSocketRequest(request) {
  const webSocketPair = new WebSocketPair();
  const [client, webSocket] = Object.values(webSocketPair);
  webSocket.accept();

  let address = "";
  let portWithRandomLog = "";
  const log = (info, event) => {
    console.log(`[${address}:${portWithRandomLog}] ${info}`, event || "");
  };

  const earlyDataHeader = request.headers.get("sec-websocket-protocol") || "";
  const readableWebSocketStream = makeReadableWebSocketStream(webSocket, earlyDataHeader, log);
  
  let remoteSocketWrapper = { value: null };
  let udpStreamWrite = null;
  let isDns = false;

  readableWebSocketStream.pipeTo(
    new WritableStream({
      async write(chunk, controller) {
        if (isDns && udpStreamWrite) {
          return udpStreamWrite(chunk);
        }

        if (remoteSocketWrapper.value) {
          const writer = remoteSocketWrapper.value.writable.getWriter();
          await writer.write(chunk);
          writer.releaseLock();
          return;
        }

        try {
          const {
            hasError,
            message,
            portRemote = 443,
            addressRemote = "",
            rawDataIndex,
            vlessVersion = new Uint8Array([0, 0]),
            isUDP,
          } = await processVlessHeader(chunk, userID);

          address = addressRemote;
          portWithRandomLog = `${portRemote}--${Math.random()} ${isUDP ? "udp " : "tcp "}`;

          if (hasError) {
            throw new Error(message);
          }

          if (isUDP) {
            if (portRemote === 53) {
              isDns = true;
            } else {
              throw new Error("UDP proxy only enable for DNS which is port 53");
            }
          }

          const vlessResponseHeader = new Uint8Array([vlessVersion[0], 0]);
          const rawClientData = chunk.slice(rawDataIndex);

          if (isDns) {
            const { write } = await handleUDPOutBound(webSocket, vlessResponseHeader, log);
            udpStreamWrite = write;
            udpStreamWrite(rawClientData);
            return;
          }

          handleTCPOutBound(
            remoteSocketWrapper,
            addressRemote,
            portRemote,
            rawClientData,
            webSocket,
            vlessResponseHeader,
            log
          );
        } catch (error) {
          log("Process header error:", error.message);
          throw error;
        }
      },
      close() {
        log(`readableWebSocketStream is closed`);
      },
      abort(reason) {
        log(`readableWebSocketStream is aborted`, JSON.stringify(reason));
      },
    })
  ).catch((err) => {
    log("readableWebSocketStream pipeTo error", err);
  });

  return new Response(null, { status: 101, webSocket: client });
}

function makeReadableWebSocketStream(webSocket, earlyDataHeader, log) {
  let readableStreamCancel = false;
  
  const stream = new ReadableStream({
    start(controller) {
      webSocket.addEventListener("message", (event) => {
        if (readableStreamCancel) return;
        const message = event.data;
        controller.enqueue(message);
      });

      webSocket.addEventListener("close", () => {
        safeCloseWebSocket(webSocket);
        if (readableStreamCancel) return;
        controller.close();
      });

      webSocket.addEventListener("error", (err) => {
        log("webSocketServer has error");
        controller.error(err);
      });

      // Handle early data
      const { earlyData, error } = base64ToArrayBuffer(earlyDataHeader);
      if (error) {
        controller.error(error);
      } else if (earlyData) {
        controller.enqueue(earlyData);
      }
    },

    pull(controller) {
      // Backpressure handling
    },

    cancel(reason) {
      if (readableStreamCancel) return;
      log(`ReadableStream was canceled, due to ${reason}`);
      readableStreamCancel = true;
      safeCloseWebSocket(webSocket);
    },
  });

  return stream;
}

async function processVlessHeader(vlessBuffer, userID) {
  if (vlessBuffer.byteLength < 24) {
    return {
      hasError: true,
      message: "invalid data",
    };
  }

  const version = new Uint8Array(vlessBuffer.slice(0, 1));
  let isValidUser = false;
  let isUDP = false;
  
  const slicedBuffer = new Uint8Array(vlessBuffer.slice(1, 17));
  const slicedBufferString = stringify(slicedBuffer);

  const uuids = userID.includes(",") ? userID.split(",") : [userID];
  isValidUser = uuids.some((userUuid) => slicedBufferString === userUuid.trim());

  console.log(`userID: ${slicedBufferString}, expected: ${userID}`);

  if (!isValidUser) {
    return {
      hasError: true,
      message: "invalid user",
    };
  }

  const optLength = new Uint8Array(vlessBuffer.slice(17, 18))[0];
  const command = new Uint8Array(vlessBuffer.slice(18 + optLength, 18 + optLength + 1))[0];

  if (command === 1) {
    // TCP
  } else if (command === 2) {
    isUDP = true;
  } else {
    return {
      hasError: true,
      message: `command ${command} is not supported, command 01-tcp,02-udp`,
    };
  }

  const portIndex = 18 + optLength + 1;
  const portBuffer = vlessBuffer.slice(portIndex, portIndex + 2);
  const portRemote = new DataView(portBuffer).getUint16(0);

  let addressIndex = portIndex + 2;
  const addressBuffer = new Uint8Array(vlessBuffer.slice(addressIndex, addressIndex + 1));
  const addressType = addressBuffer[0];
  let addressLength = 0;
  let addressValueIndex = addressIndex + 1;
  let addressValue = "";

  switch (addressType) {
    case 1:
      addressLength = 4;
      addressValue = new Uint8Array(vlessBuffer.slice(addressValueIndex, addressValueIndex + addressLength)).join(".");
      break;
    case 2:
      addressLength = new Uint8Array(vlessBuffer.slice(addressValueIndex, addressValueIndex + 1))[0];
      addressValueIndex += 1;
      addressValue = new TextDecoder().decode(vlessBuffer.slice(addressValueIndex, addressValueIndex + addressLength));
      break;
    case 3:
      addressLength = 16;
      const dataView = new DataView(vlessBuffer.slice(addressValueIndex, addressValueIndex + addressLength));
      const ipv6 = [];
      for (let i = 0; i < 8; i++) {
        ipv6.push(dataView.getUint16(i * 2).toString(16));
      }
      addressValue = ipv6.join(":");
      break;
    default:
      return {
        hasError: true,
        message: `invalid addressType is ${addressType}`,
      };
  }

  if (!addressValue) {
    return {
      hasError: true,
      message: `addressValue is empty, addressType is ${addressType}`,
    };
  }

  return {
    hasError: false,
    addressRemote: addressValue,
    addressType,
    portRemote,
    rawDataIndex: addressValueIndex + addressLength,
    vlessVersion: version,
    isUDP,
  };
}

async function handleTCPOutBound(remoteSocket, addressRemote, portRemote, rawClientData, webSocket, vlessResponseHeader, log) {
  async function connectAndWrite(address, port) {
    // Handle IP address format
    if (/^(?:(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?).){3}(?:25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$/.test(address)) {
      address = `www.${address}.sslip.io`;
    }

    const tcpSocket = connect({
      hostname: address,
      port: port,
    });
    
    remoteSocket.value = tcpSocket;
    log(`connected to ${address}:${port}`);
    
    const writer = tcpSocket.writable.getWriter();
    await writer.write(rawClientData);
    writer.releaseLock();
    return tcpSocket;
  }

  async function retry() {
    try {
      const tcpSocket = await connectAndWrite(proxyIP || addressRemote, parseInt(proxyPort) || portRemote);
      tcpSocket.closed
        .catch((error) => {
          console.log("retry tcpSocket closed error", error);
        })
        .finally(() => {
          safeCloseWebSocket(webSocket);
        });
      remoteSocketToWS(tcpSocket, webSocket, vlessResponseHeader, null, log);
    } catch (error) {
      log("Retry connection failed:", error.message);
      safeCloseWebSocket(webSocket);
    }
  }

  try {
    const tcpSocket = await connectAndWrite(addressRemote, portRemote);
    remoteSocketToWS(tcpSocket, webSocket, vlessResponseHeader, retry, log);
  } catch (error) {
    log("Initial connection failed, trying proxy:", error.message);
    await retry();
  }
}

async function remoteSocketToWS(remoteSocket, webSocket, vlessResponseHeader, retry, log) {
  let vlessHeader = vlessResponseHeader;
  let hasIncomingData = false;

  await remoteSocket.readable
    .pipeTo(
      new WritableStream({
        start() {},
        async write(chunk, controller) {
          hasIncomingData = true;
          if (webSocket.readyState !== 1) {
            controller.error("webSocket.readyState is not open");
          }
          if (vlessHeader) {
            webSocket.send(await new Blob([vlessHeader, chunk]).arrayBuffer());
            vlessHeader = null;
          } else {
            webSocket.send(chunk);
          }
        },
        close() {
          log(`remoteConnection readable is closed with hasIncomingData is ${hasIncomingData}`);
        },
        abort(reason) {
          console.error(`remoteConnection readable abort`, reason);
        },
      })
    )
    .catch((error) => {
      console.error(`remoteSocketToWS has exception`, error.stack || error);
      safeCloseWebSocket(webSocket);
    });

  if (hasIncomingData === false && retry) {
    log(`retry connection`);
    retry();
  }
}

async function handleUDPOutBound(webSocket, vlessResponseHeader, log) {
  let isVlessHeaderSent = false;
  const transformStream = new TransformStream({
    start(controller) {},
    transform(chunk, controller) {
      for (let index = 0; index < chunk.byteLength; ) {
        const lengthBuffer = chunk.slice(index, index + 2);
        const udpPacketLength = new DataView(lengthBuffer).getUint16(0);
        const udpData = new Uint8Array(chunk.slice(index + 2, index + 2 + udpPacketLength));
        index = index + 2 + udpPacketLength;
        controller.enqueue(udpData);
      }
    },
    flush(controller) {},
  });

  transformStream.readable
    .pipeTo(
      new WritableStream({
        async write(chunk) {
          const resp = await fetch("https://cloudflare-dns.com/dns-query", {
            method: "POST",
            headers: {
              "content-type": "application/dns-message",
            },
            body: chunk,
          });
          const dnsQueryResult = await resp.arrayBuffer();
          const udpSize = dnsQueryResult.byteLength;
          const udpSizeBuffer = new Uint8Array([(udpSize >> 8) & 0xff, udpSize & 0xff]);
          
          if (webSocket.readyState === 1) {
            log(`doh success and dns message length is ${udpSize}`);
            if (isVlessHeaderSent) {
              webSocket.send(await new Blob([udpSizeBuffer, dnsQueryResult]).arrayBuffer());
            } else {
              webSocket.send(await new Blob([vlessResponseHeader, udpSizeBuffer, dnsQueryResult]).arrayBuffer());
              isVlessHeaderSent = true;
            }
          }
        },
      })
    )
    .catch((error) => {
      log("dns udp has error" + error);
    });

  const writer = transformStream.writable.getWriter();

  return {
    write(chunk) {
      writer.write(chunk);
    },
  };
}

function safeCloseWebSocket(socket) {
  try {
    if (socket.readyState === 1 || socket.readyState === 2) {
      socket.close();
    }
  } catch (error) {
    console.error("safeCloseWebSocket error", error);
  }
}

function base64ToArrayBuffer(base64Str) {
  if (!base64Str) {
    return { error: null };
  }
  try {
    base64Str = base64Str.replace(/-/g, "+").replace(/_/g, "/");
    const decode = atob(base64Str);
    const arrayBuffer = Uint8Array.from(decode, (c) => c.charCodeAt(0));
    return { earlyData: arrayBuffer.buffer, error: null };
  } catch (error) {
    return { error };
  }
}

function getVlessConfig(userID, hostName) {
  const wsConfig = `vless://${userID}@${hostName}:8880?encryption=none&security=none&type=ws&host=${hostName}&path=%2F%3Fed%3D2560#${hostName}`;
  const wssConfig = `vless://${userID}@${hostName}:8443?encryption=none&security=tls&type=ws&host=${hostName}&sni=${hostName}&fp=random&path=%2F%3Fed%3D2560#${hostName}`;
  
  return `
    <!DOCTYPE html>
    <html>
    <head>
        <title>Vless Configuration</title>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <style>
            body { font-family: Arial, sans-serif; margin: 20px; }
            .config { background: #f5f5f5; padding: 10px; margin: 10px 0; border-radius: 5px; word-break: break-all; }
            button { background: #007cba; color: white; border: none; padding: 8px 16px; border-radius: 4px; cursor: pointer; margin: 5px; }
            button:hover { background: #005a87; }
            .note { background: #e7f3ff; padding: 15px; border-left: 4px solid #007cba; margin: 20px 0; }
        </style>
    </head>
    <body>
        <h1>Cloudflare Workers Vless Proxy</h1>
        
        <div class="note">
            <strong>ProxyIP:</strong> ${proxyIP}:${proxyPort}<br>
            <strong>UUID:</strong> ${userID}
        </div>

        <h3>1. Vless + WS (HTTP)</h3>
        <div class="config">${wsConfig}</div>
        <button onclick="copyToClipboard('${wsConfig}')">Copy WS Config</button>
        
        <h3>2. Vless + WSS (HTTPS)</h3>
        <div class="config">${wssConfig}</div>
        <button onclick="copyToClipboard('${wssConfig}')">Copy WSS Config</button>
        
        <h3>3. Subscription Link</h3>
        <div class="config">https://${hostName}/${userID}/sub</div>
        <button onclick="copyToClipboard('https://${hostName}/${userID}/sub')">Copy Subscription</button>
        
        <h3>Client Parameters:</h3>
        <ul>
            <li><strong>Address:</strong> ${hostName} or optimized IP</li>
            <li><strong>Port:</strong> 80,8080,8880,2052,2082,2086,2095 (HTTP) | 443,8443,2053,2083,2087,2096 (HTTPS)</li>
            <li><strong>UUID:</strong> ${userID}</li>
            <li><strong>Transport:</strong> ws</li>
            <li><strong>Host:</strong> ${hostName}</li>
            <li><strong>Path:</strong> /?ed=2560</li>
            <li><strong>TLS:</strong> Enable for HTTPS ports</li>
        </ul>
        
        <script>
        function copyToClipboard(text) {
            if (navigator.clipboard) {
                navigator.clipboard.writeText(text).then(() => {
                    alert('Copied to clipboard!');
                }).catch(err => {
                    fallbackCopyTextToClipboard(text);
                });
            } else {
                fallbackCopyTextToClipboard(text);
            }
        }
        
        function fallbackCopyTextToClipboard(text) {
            const textArea = document.createElement("textarea");
            textArea.value = text;
            textArea.style.top = "0";
            textArea.style.left = "0";
            textArea.style.position = "fixed";
            document.body.appendChild(textArea);
            textArea.focus();
            textArea.select();
            try {
                document.execCommand('copy');
                alert('Copied to clipboard!');
            } catch (err) {
                alert('Failed to copy');
            }
            document.body.removeChild(textArea);
        }
        </script>
    </body>
    </html>
  `;
}

function getSubscription(userID, hostName) {
  const configs = [];
  
  // HTTP configs
  IPs.http.forEach((ip, i) => {
    ports.http.forEach((port, j) => {
      configs.push(`vless://${userID}@${ip}:${port}?encryption=none&security=none&fp=randomized&type=ws&host=${hostName}&path=%2F%3Fed%3D2560#CF_V${i+1}_${ip}_${port}`);
    });
  });

  // HTTPS configs  
  IPs.https.forEach((ip, i) => {
    ports.https.forEach((port, j) => {
      configs.push(`vless://${userID}@${ip}:${port}?encryption=none&security=tls&sni=${hostName}&fp=randomized&type=ws&host=${hostName}&path=%2F%3Fed%3D2560#CF_V${i+4}_${ip}_${port}`);
    });
  });

  return btoa(configs.join('\n'));
}

// Utility functions
const byteToHex = [];
for (let i = 0; i < 256; ++i) {
  byteToHex.push((i + 256).toString(16).slice(1));
}

function unsafeStringify(arr, offset = 0) {
  return (
    byteToHex[arr[offset + 0]] +
    byteToHex[arr[offset + 1]] +
    byteToHex[arr[offset + 2]] +
    byteToHex[arr[offset + 3]] +
    "-" +
    byteToHex[arr[offset + 4]] +
    byteToHex[arr[offset + 5]] +
    "-" +
    byteToHex[arr[offset + 6]] +
    byteToHex[arr[offset + 7]] +
    "-" +
    byteToHex[arr[offset + 8]] +
    byteToHex[arr[offset + 9]] +
    "-" +
    byteToHex[arr[offset + 10]] +
    byteToHex[arr[offset + 11]] +
    byteToHex[arr[offset + 12]] +
    byteToHex[arr[offset + 13]] +
    byteToHex[arr[offset + 14]] +
    byteToHex[arr[offset + 15]]
  ).toLowerCase();
}

function stringify(arr, offset = 0) {
  const uuid = unsafeStringify(arr, offset);
  if (!isValidUUID(uuid)) {
    throw TypeError("Stringified UUID is invalid");
  }
  return uuid;
}
