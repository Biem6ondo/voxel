
const http = require("http");
const WebSocket = require("ws");

let stringifyLib;

try {
    stringifyLib = require("fast-stringify");
} catch {
    stringifyLib = null;
}

const fastStringify =
    typeof stringifyLib === "function"
        ? stringifyLib
        : stringifyLib && typeof stringifyLib.stringify === "function"
            ? stringifyLib.stringify
            : stringifyLib && typeof stringifyLib.default === "function"
                ? stringifyLib.default
                : JSON.stringify;

const OPEN = WebSocket.OPEN;

const hosts = new Map();
const clients = new Map();
const roomMembers = new Map();

const server = http.createServer((req, res) => {
    res.writeHead(200, {
        "Content-Type": "text/plain"
    });
    res.end("DeltaVoxel WebSocket Server Online");
});

const wss = new WebSocket.Server({
    server,
    perMessageDeflate: false,
    maxPayload: 1024 * 1024
});

function pack(data) {
    try {
        return fastStringify(data);
    } catch {
        return JSON.stringify(data);
    }
}

function sendRaw(ws, raw) {
    if (ws && ws.readyState === OPEN) {
        if (ws.bufferedAmount > 1024 * 1024) return;
        ws.send(raw);
    }
}

function send(ws, data) {
    if (!ws || ws.readyState !== OPEN) return;

    const raw = pack(data);

    if (typeof raw === "string") {
        sendRaw(ws, raw);
    }
}

function resetMeta(ws) {
    if (!ws || !ws.meta) return;

    ws.meta.type = null;
    ws.meta.id = null;
    ws.meta.name = null;
    ws.meta.hostId = null;
}

function addToRoom(hostId, name) {
    let members = roomMembers.get(hostId);

    if (!members) {
        members = new Set();
        roomMembers.set(hostId, members);
    }

    members.add(name);
}

function removeFromRoom(hostId, name) {
    const members = roomMembers.get(hostId);

    if (!members) return;

    members.delete(name);

    if (members.size === 0) {
        roomMembers.delete(hostId);
    }
}

function isNameTaken(name) {
    return clients.has(name);
}

function closeRoom(hostId) {
    const host = hosts.get(hostId);

    if (!host) return;

    const members = roomMembers.get(hostId);

    if (members) {
        for (const name of members) {
            const client = clients.get(name);

            if (!client) continue;

            if (client.ws !== host.ws) {
                send(client.ws, {
                    type: "HostClosed"
                });
            }

            clients.delete(name);
            resetMeta(client.ws);
        }
    }

    roomMembers.delete(hostId);
    hosts.delete(hostId);

    resetMeta(host.ws);
}

function publicHostsList() {
    const list = [];

    for (const host of hosts.values()) {
        if (host.IsPrivate) continue;

        list.push({
            id: host.id,
            name: host.name,
            HostName: host.HostName,
            IsPrivate: host.IsPrivate,
            playerCount: roomMembers.get(host.id)?.size || 0
        });
    }

    return list;
}

function getHostFromSocket(ws) {
    if (ws.meta.type === "host") {
        return hosts.get(ws.meta.id);
    }

    if (ws.meta.type === "client") {
        return hosts.get(ws.meta.hostId);
    }

    return null;
}

wss.on("connection", ws => {
    ws.meta = {
        type: null,
        id: null,
        name: null,
        hostId: null
    };

    ws.on("message", msg => {
        let data;

        try {
            data = JSON.parse(msg);
        } catch {
            return;
        }

        if (!data || typeof data !== "object") return;
        if (typeof data.type !== "string") return;

        if (data.type === "GetHosts") {
            send(ws, {
                type: "Hosts",
                list: publicHostsList()
            });
            return;
        }

        if (data.type === "Host") {
            if (ws.meta.hostId) {
                send(ws, {
                    type: "AlreadyJoined",
                    id: ws.meta.hostId
                });
                return;
            }

            if (typeof data.id !== "string") return;
            if (typeof data.name !== "string") return;

            const id = data.id.trim();
            const name = data.name.trim();

            if (!id || !name) return;

            if (hosts.has(id)) {
                send(ws, {
                    type: "HostAlreadyExists"
                });
                return;
            }

            if (isNameTaken(name)) {
                send(ws, {
                    type: "NameTaken",
                    name
                });
                return;
            }

            const hostName =
                typeof data.HostName === "string" &&
                data.HostName.trim() !== ""
                    ? data.HostName.trim()
                    : `${name}'s Host`;

            const isPrivate = Boolean(data.IsPrivate);
            const now = Date.now();

            ws.meta.type = "host";
            ws.meta.id = id;
            ws.meta.name = name;
            ws.meta.hostId = id;

            hosts.set(id, {
                ws,
                id,
                name,
                HostName: hostName,
                IsPrivate: isPrivate,
                createdAt: now
            });

            clients.set(name, {
                ws,
                hostId: id,
                joinedAt: now
            });

            addToRoom(id, name);

            send(ws, {
                type: "HostCreated",
                id,
                name,
                HostName: hostName,
                IsPrivate: isPrivate
            });

            send(ws, {
                type: "ClientJoined",
                name
            });

            return;
        }

        if (data.type === "JoinHost") {
            if (ws.meta.hostId) {
                send(ws, {
                    type: "AlreadyJoined",
                    id: ws.meta.hostId
                });
                return;
            }

            if (typeof data.id !== "string") return;
            if (typeof data.name !== "string") return;

            const id = data.id.trim();
            const name = data.name.trim();

            if (!id || !name) return;

            const host = hosts.get(id);

            if (!host) {
                send(ws, {
                    type: "HostNotFound"
                });
                return;
            }

            if (isNameTaken(name)) {
                send(ws, {
                    type: "NameTaken",
                    name
                });
                return;
            }

            ws.meta.type = "client";
            ws.meta.name = name;
            ws.meta.hostId = id;

            clients.set(name, {
                ws,
                hostId: id,
                joinedAt: Date.now()
            });

            addToRoom(id, name);

            send(host.ws, {
                type: "ClientJoined",
                name
            });

            send(ws, {
                type: "JoinedHost",
                id
            });

            return;
        }

        if (data.type === "LeaveHost") {
            if (!ws.meta.hostId) return;

            const hostId = ws.meta.hostId;
            const host = hosts.get(hostId);

            if (!host) {
                resetMeta(ws);
                send(ws, { type: "LeftHost" });
                return;
            }

            const targetName =
                typeof data.name === "string" &&
                data.name.trim() !== ""
                    ? data.name.trim()
                    : ws.meta.name;

            if (ws.meta.type === "client") {
                if (targetName !== ws.meta.name) return;

                const name = ws.meta.name;
                const client = clients.get(name);

                if (client && client.ws === ws) {
                    clients.delete(name);
                }

                removeFromRoom(hostId, name);

                send(host.ws, {
                    type: "LeaveHost",
                    name
                });

                resetMeta(ws);
                send(ws, { type: "LeftHost" });
                return;
            }

            if (ws.meta.type === "host") {
                const currentHostId = ws.meta.id;

                if (targetName && targetName !== ws.meta.name) {
                    const target = clients.get(targetName);

                    if (!target) return;
                    if (target.hostId !== currentHostId) return;
                    if (target.ws === ws) return;

                    clients.delete(targetName);
                    removeFromRoom(currentHostId, targetName);

                    send(target.ws, {
                        type: "HostKicked"
                    });

                    send(ws, {
                        type: "ClientKicked",
                        name: targetName
                    });

                    resetMeta(target.ws);
                    return;
                }

                closeRoom(currentHostId);
                return;
            }
        }

        if (data.type === "FireServer") {
            const host = getHostFromSocket(ws);

            if (!host) return;

            send(host.ws, {
                ...data,
                type: "FireServer",
                name: ws.meta.name
            });

            return;
        }

        if (data.type === "FireClient") {
            if (ws.meta.type !== "host") return;
            if (typeof data.name !== "string") return;

            const targetName = data.name.trim();

            if (!targetName) return;

            const target = clients.get(targetName);

            if (!target) return;
            if (target.hostId !== ws.meta.id) return;

            send(target.ws, {
                ...data,
                type: "FireClient",
                from: ws.meta.name
            });

            return;
        }

        if (data.type === "FireAllClients") {
            if (ws.meta.type !== "host") return;

            const hostId = ws.meta.id;
            const members = roomMembers.get(hostId);

            if (!members || members.size === 0) return;

            const raw = pack({
                ...data,
                type: "FireClient",
                from: "all"
            });

            if (typeof raw !== "string") return;

            for (const name of members) {
                const client = clients.get(name);

                if (client) {
                    sendRaw(client.ws, raw);
                }
            }

            return;
        }

        if (data.type === "FireSomeClients") {
            if (ws.meta.type !== "host") return;
            if (!Array.isArray(data.name)) return;

            const hostId = ws.meta.id;

            for (const rawName of data.name) {
                if (typeof rawName !== "string") continue;

                const targetName = rawName.trim();

                if (!targetName) continue;

                const target = clients.get(targetName);

                if (!target || target.hostId !== hostId) continue;

                send(target.ws, {
                    ...data,
                    type: "FireClient",
                    from: ws.meta.name,
                    name: targetName
                });
            }

            return;
        }
    });

    ws.on("close", () => {
        const meta = ws.meta;

        if (!meta) return;

        if (meta.type === "host") {
            closeRoom(meta.id);
            return;
        }

        if (meta.type === "client") {
            const name = meta.name;
            const hostId = meta.hostId;
            const client = clients.get(name);

            if (client && client.ws === ws) {
                clients.delete(name);
            }

            removeFromRoom(hostId, name);

            const host = hosts.get(hostId);

            resetMeta(ws);

            if (host) {
                send(host.ws, {
                    type: "LeaveHost",
                    name
                });
            }
        }
    });

    ws.on("error", () => {});
});

wss.on("error", err => {
    console.error("[WebSocket Server]", err.message);
});

server.on("error", err => {
    console.error("[HTTP Server]", err.message);
});

const PORT = process.env.PORT || 8080;

server.listen(PORT, "0.0.0.0", () => {
    console.log("WebSocket Server running on port " + PORT);
});
