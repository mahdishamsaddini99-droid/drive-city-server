// ======================================================
// DRIVE CITY — سرور آنلاین نسخه ۶
// ======================================================
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;

// ---------- شناسه‌های ثابت ----------
const PERMANENT_BANS = ['76380858', '64687465'];
const BLUE_TICK_IDS = ['24710535', '66541675', '86523564'];
const GOLD_PANEL_IDS = ['24710535', '66541675', '86523564'];
const INFINITE_COINS_IDS = ['24710535', '86523564'];
const INFINITE_COINS = 999999999999;
const PERMANENT_BAN_REASON = 'نقض قوانین';

const hasTickFor = pid => BLUE_TICK_IDS.includes(String(pid));

const GOLD_END_AT = Date.UTC(2027, 0, 20, 8, 30, 0);
const hasGoldPanel = pid =>
  Date.now() < GOLD_END_AT && GOLD_PANEL_IDS.includes(String(pid));

const isInfiniteCoins = pid => INFINITE_COINS_IDS.includes(String(pid));

// ---------- نسخه بازی ----------
const ALLOWED_VERSION = '1.1.1';
const ENFORCE_VERSION = true;

// ---------- کدهای هدیه ----------
const GIFT_CODES = {
  "انلاین": 1000,
  "4829163750": 100,
  "7391846250": 100,
  "1582749306": 100,
  "483729165048372": 1000,
  "927465183027465": 1000,
  "48372619504837261": 2000,
  "استودیو زامبی": 1000,
  "انتشار بازی": 1000,
  "CLAN_ADRENALIX": 1000,
  "LM_ROMEO": 1000,
  "بروزرسانی": 1000,
  "اپدیت": 1000,
  "256895653568": 10000,
  "5656565656999": 10000,
  "919461946846429454": 10000,
  "65692222233333": 10000,
  "معدن": 1000
};

// ---------- سرورها ----------
const SERVERS = [
  { id: 'main', name: 'سرور اصلی', capacity: 30 },
  { id: 'artin', name: 'سرور آرتین', capacity: 30 },
  { id: 'yalda', name: 'سرور یلدا', capacity: 30 }
];

const findServer = id =>
  SERVERS.find(s => s.id === String(id)) || null;

const roomOf = p =>
  'srv:' + ((p && p.server) || SERVERS[0].id);

// ---------- آیتم‌ها ----------
const ITEM_LIFETIME_MS = 5 * 60 * 1000;
const MAX_DROPPED_ITEMS = 1000;
const MAX_DROP_PER_CALL = 100;

const ITEM_TYPES = [
  'pizza', 'carrot', 'cabbage', 'onion',
  'egg', 'gem', 'shell', 'necklace'
];

const PARKABLE_CARS = [
  'simple', 'tesla', 'challenger', 'cb1300',
  'minibus', 'pars', 'gclass', 'foodvan',
  'monster', 'honda125', 'heli'
];

const CAR_COLOR_IDS = [
  'gold', 'white', 'black', 'red',
  'pink', 'purple', 'blue', 'special'
];

const cleanColor = c =>
  CAR_COLOR_IDS.includes(String(c)) ? String(c) : 'white';

const SUSP_MIN = -0.3;
const SUSP_MAX = 1.2;

const cleanSusp = v => {
  const n = Number(v);
  if (!Number.isFinite(n)) return 0;
  return Math.round(
    Math.max(SUSP_MIN, Math.min(SUSP_MAX, n)) * 100
  ) / 100;
};

const SEAT_CAP = {
  minibus: 18,
  foodvan: 6,
  monster: 4,
  honda125: 2,
  cb1300: 2,
  nissan: 2,
  gclass: 7,
  pars: 5,
  tesla: 5,
  challenger: 4,
  simple: 4,
  heli: 4,
  jetski: 2
};

const seatCapOf = t => SEAT_CAP[t] || 4;
const BOARD_DISTANCE = 12;

// ---------- Express و Socket.IO ----------
const app = express();
app.use(express.json());

const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling'],
  pingTimeout: 60000,
  pingInterval: 25000
});

// ======================================================
// ذخیره سازی
// ======================================================

const { MongoClient } = require('mongodb');

const MONGODB_URI = process.env.MONGODB_URI || '';
const DATA_DIR = fs.existsSync('/data') ? '/data' : __dirname;

let kvCol = null;
const savers = [];

function readJson(file, fallback) {
  try {
    if (fs.existsSync(file)) {
      return JSON.parse(fs.readFileSync(file, 'utf8')) || fallback;
    }
  } catch (e) {
    console.error('خطا در خوندن', file, e.message);
  }
  return fallback;
}

async function initStorage() {
  if (!MONGODB_URI) {
    console.warn('⚠️ MONGODB_URI تنظیم نشده!');
    return;
  }

  const client = new MongoClient(MONGODB_URI, {
    serverSelectionTimeoutMS: 20000
  });

  await client.connect();

  kvCol = client
    .db(process.env.MONGODB_DB || 'drivecity')
    .collection('kv');

  console.log('✅ به MongoDB وصل شد');
}

async function loadBlob(name, fallback) {
  if (kvCol) {
    const doc = await kvCol.findOne({ _id: name });

    if (doc && typeof doc.json === 'string') {
      return JSON.parse(doc.json) || fallback;
    }
  }

  return readJson(
    path.join(DATA_DIR, name + '.json'),
    fallback
  );
}

function makeSaver(name, getData) {
  let timer = null;
  let chain = Promise.resolve();

  const write = () => {
    chain = chain.then(async () => {
      try {
        const json = JSON.stringify(getData());

        if (kvCol) {
          await kvCol.replaceOne(
            { _id: name },
            {
              _id: name,
              json,
              updatedAt: new Date()
            },
            { upsert: true }
          );
        } else {
          fs.writeFileSync(
            path.join(DATA_DIR, name + '.json'),
            json,
            'utf8'
          );
        }
      } catch (e) {
        console.error('خطا در ذخیره', name, e.message);
      }
    });

    return chain;
  };

  savers.push(() => {
    if (timer) {
      clearTimeout(timer);
      timer = null;
    }
    return write();
  });

  return () => {
    if (timer) return;

    timer = setTimeout(() => {
      timer = null;
      write();
    }, 1500);
  };
}

async function flushAll() {
  await Promise.all(savers.map(f => f()));
}

process.on('SIGTERM', () => {
  flushAll().finally(() => process.exit(0));
});

process.on('SIGINT', () => {
  flushAll().finally(() => process.exit(0));
});

let bans = {};
let playersDB = {};
let jailedPlayers = {};
let usersDB = {};

let saveBans = () => {};
let savePlayersDB = () => {};
let saveJails = () => {};
let saveUsers = () => {};

// ======================================================
// حافظه لحظه‌ای
// ======================================================

const players = {};
const playerIdToSocket = {};
const droppedItems = {};
const droppedItemRooms = {};
const parkedCars = {};
const ridersByOwner = {};
const riderOwner = {};

function serverOnline(id, exceptSid) {
  let n = 0;

  for (const sid in players) {
    if (
      sid !== exceptSid &&
      players[sid].server === id
    ) n++;
  }

  return n;
}

function serversInfo() {
  return SERVERS.map(s => ({
    id: s.id,
    name: s.name,
    capacity: s.capacity,
    online: serverOnline(s.id)
  }));
}

function countRiders(ownerId) {
  const list = ridersByOwner[ownerId];
  return list ? list.filter(Boolean).length : 0;
}

function ejectRiders(ownerId, pos) {
  const list = ridersByOwner[ownerId];
  if (!list) return;

  let i = 0;

  list.forEach(pid => {
    if (!pid) return;

    delete riderOwner[pid];

    const sid = playerIdToSocket[pid];

    if (sid) {
      const ang = i * (Math.PI / 3);
      const r = 3 + Math.floor(i / 6) * 1.2;

      io.to(sid).emit('rideEnded', {
        x: pos.x + Math.cos(ang) * r,
        y: Math.max(0, pos.y || 0),
        z: pos.z + Math.sin(ang) * r
      });
    }

    i++;
  });

  delete ridersByOwner[ownerId];
}

function removeRider(pid) {
  const ownerId = riderOwner[pid];
  if (!ownerId) return;

  delete riderOwner[pid];

  const list = ridersByOwner[ownerId];

  if (list) {
    const i = list.indexOf(pid);

    if (i >= 0) list[i] = null;

    if (!list.some(Boolean)) {
      delete ridersByOwner[ownerId];
    }
  }

  const osid = playerIdToSocket[ownerId];
  const name = (playersDB[pid] && playersDB[pid].name) || 'بازیکن';

  if (osid) {
    io.to(osid).emit('passengerLeft', { name });
  }
}

// ======================================================
// اکانت
// ======================================================

function hashPassword(pw, salt) {
  return crypto.scryptSync(
    String(pw),
    salt,
    32
  ).toString('hex');
}

function checkPassword(user, pw) {
  const a = Buffer.from(
    hashPassword(pw, user.salt),
    'hex'
  );

  const b = Buffer.from(user.hash, 'hex');

  return a.length === b.length &&
    crypto.timingSafeEqual(a, b);
}

function newPlayerId() {
  const used = new Set(
    Object.values(usersDB).map(u => u.playerId)
  );

  let id;

  do {
    id = String(
      Math.floor(10000000 + Math.random() * 90000000)
    );
  } while (
    used.has(id) ||
    playersDB[id] ||
    PERMANENT_BANS.includes(id) ||
    BLUE_TICK_IDS.includes(id) ||
    GOLD_PANEL_IDS.includes(id)
  );

  return id;
}

// ======================================================
// بن
// ======================================================

function isBanned(playerId) {
  if (!playerId) return null;

  const pid = String(playerId);

  if (PERMANENT_BANS.includes(pid)) {
    return {
      until: 0,
      reason: PERMANENT_BAN_REASON,
      bannedAt: 0,
      permanent: true
    };
  }

  const rec = bans[pid];

  if (!rec) return null;

  if (rec.until === 0) return rec;

  if (Date.now() < rec.until) return rec;

  delete bans[pid];
  saveBans();

  return null;
}

function kickIfBanned(playerId) {
  const ban = isBanned(playerId);
  if (!ban) return;

  const sid = playerIdToSocket[playerId];
  const sock = sid && io.sockets.sockets.get(sid);

  if (sock) {
    sock.emit('youAreBanned', {
      until: ban.until,
      reason: ban.reason
    });

    setTimeout(() => sock.disconnect(true), 4000);
  }
}

function recordPlayer(playerId, name) {
  if (!playerId) return false;

  let created = false;
  const now = Date.now();
  const tick = hasTickFor(playerId);

  if (playersDB[playerId]) {
    playersDB[playerId].name = name;
    playersDB[playerId].hasBlueTick = tick;
    playersDB[playerId].lastSeen = now;
  } else {
    created = true;

    playersDB[playerId] = {
      playerId,
      name,
      hasBlueTick: tick,
      coins: 0,
      diamonds: 0,
      inventory: {
        carrot: 0,
        cabbage: 0,
        onion: 0,
        egg: 0,
        gem: 0,
        shell: 0,
        necklace: 0
      },
      firstSeen: now,
      lastSeen: now
    };
  }

  if (isInfiniteCoins(playerId)) {
    playersDB[playerId].coins = INFINITE_COINS;
  }

  savePlayersDB();

  return created;
}

setInterval(() => {
  const now = Date.now();
  let changed = false;

  for (const pid in bans) {
    if (
      bans[pid].until !== 0 &&
      now >= bans[pid].until
    ) {
      delete bans[pid];
      changed = true;
    }
  }

  if (changed) saveBans();
}, 60000);

// ======================================================
// آیتم‌ها و ماشین‌ها
// ======================================================

function removeItem(id, pickerId, type) {
  if (!droppedItems[id]) return false;

  const rmTmp =
    'srv:' + (droppedItems[id].server || SERVERS[0].id);

  droppedItemRooms[id] = rmTmp;

  delete droppedItems[id];

  const rm = droppedItemRooms[id];
  delete droppedItemRooms[id];

  io.to(rm || 'srv:' + SERVERS[0].id).emit(
    'itemPickedUp',
    { id, pickerId, type }
  );

  return true;
}

function goldActive(pid) {
  if (!hasGoldPanel(pid)) return false;

  const rec = playersDB[pid];

  return !(rec && rec.goldEnabled === false);
}

function sendGoldStatus(socket, pid) {
  socket.emit('goldStatus', {
    owned: hasGoldPanel(pid),
    enabled: goldActive(pid)
  });
}

function isDriving(vehicleType) {
  return !!vehicleType &&
    vehicleType !== 'walking' &&
    vehicleType !== 'jetski';
}

function removePlayer(sid) {
  const p = players[sid];
  if (!p) return;

  if (p.playerId) {
    ejectRiders(p.playerId, {
      x: p.x,
      y: p.y,
      z: p.z
    });

    removeRider(p.playerId);
  }

  if (
    p.playerId &&
    playerIdToSocket[p.playerId] === sid
  ) {
    delete playerIdToSocket[p.playerId];

    if (parkedCars[p.playerId]) {
      delete parkedCars[p.playerId];

      io.to(roomOf(p)).emit(
        'carUnparked',
        { ownerId: p.playerId }
      );
    }
  }

  delete players[sid];

  io.to(roomOf(p)).emit(
    'playerDisconnected',
    sid
  );
}

// ======================================================
// رتبه‌بندی
// ======================================================

function computeRanking() {
  const arr = [];

  for (const pid in playersDB) {
    if (isBanned(pid)) continue;

    const r = playersDB[pid];
    const inf = isInfiniteCoins(pid);

    const coins = inf
      ? INFINITE_COINS
      : (r.coins || 0);

    if (coins <= 0) continue;

    arr.push({
      playerId: pid,
      name: r.name || 'ناشناس',
      coins,
      inf
    });
  }

  arr.sort((a, b) => b.coins - a.coins);

  return arr;
}

function sendLeaderboardTo(socket, ranking) {
  const top = ranking.slice(0, 10).map((e, i) =>
    Object.assign({ rank: i + 1 }, e)
  );

  const p = players[socket.id];
  let me = null;

  if (p && p.playerId) {
    const idx = ranking.findIndex(
      e => e.playerId === p.playerId
    );

    if (idx >= 0) {
      me = {
        playerId: p.playerId,
        rank: idx + 1,
        coins: ranking[idx].coins,
        inf: ranking[idx].inf
      };
    } else {
      me = {
        playerId: p.playerId,
        rank: 0,
        coins:
          (playersDB[p.playerId] &&
            playersDB[p.playerId].coins) || 0,
        inf: false
      };
    }
  }

  socket.emit('leaderboard', {
    list: top,
    total: ranking.length,
    me
  });
}

setInterval(() => {
  const ranking = computeRanking();

  io.sockets.sockets.forEach(sock =>
    sendLeaderboardTo(sock, ranking)
  );
}, 20000);

// ======================================================
// ثبت بازیکن
// ======================================================

function registerPlayer(
  socket,
  playerId,
  name,
  sendState,
  serverId
) {
  const p = players[socket.id];
  if (!p) return false;

  const ban = isBanned(playerId);

  if (ban) {
    socket.emit('youAreBanned', {
      until: ban.until,
      reason: ban.reason
    });

    setTimeout(() => socket.disconnect(true), 4000);

    return false;
  }

  if (
    playerIdToSocket[playerId] &&
    playerIdToSocket[playerId] !== socket.id
  ) {
    delete playerIdToSocket[playerId];
  }

  const srv =
    findServer(serverId) ||
    findServer(p.server) ||
    SERVERS[0];

  if (p.server !== srv.id) {
    if (
      serverOnline(srv.id, socket.id) >= srv.capacity
    ) {
      socket.emit('serverFull', {
        server: srv.id,
        name: srv.name
      });

      return false;
    }

    if (p.server) {
      const oldRoom = roomOf(p);

      socket.leave(oldRoom);

      io.to(oldRoom).emit(
        'playerDisconnected',
        socket.id
      );

      if (
        parkedCars[playerId] &&
        parkedCars[playerId].server === p.server
      ) {
        delete parkedCars[playerId];

        io.to(oldRoom).emit(
          'carUnparked',
          { ownerId: playerId }
        );
      }
    }

    p.server = srv.id;
    socket.join('srv:' + srv.id);
  }

  socket.emit('serverJoined', {
    id: srv.id,
    name: srv.name
  });

  const created = recordPlayer(playerId, name);

  const first = p.playerId !== playerId;

  p.playerId = playerId;
  p.name = name;
  p.hasBlueTick = hasTickFor(playerId);

  playerIdToSocket[playerId] = socket.id;

  const pData = playersDB[playerId];

  p.goldName = goldActive(playerId);

  sendGoldStatus(socket, playerId);

  socket.emit('blueTickStatus', {
    blueTick: p.hasBlueTick
  });

  if (isInfiniteCoins(playerId)) {
    socket.emit('updateCoins', {
      coins: INFINITE_COINS
    });

    if (sendState) {
      socket.emit('updateDiamonds', {
        diamonds: pData.diamonds || 0
      });

      socket.emit('updateInventory', {
        inventory: pData.inventory
      });
    }

    p.syncLockUntil = Date.now() + 4000;

  } else if (sendState && !created) {
    socket.emit('updateCoins', {
      coins: pData.coins || 0
    });

    socket.emit('updateDiamonds', {
      diamonds: pData.diamonds || 0
    });

    socket.emit('updateInventory', {
      inventory: pData.inventory
    });

    p.syncLockUntil = Date.now() + 4000;
  }

  const currentPlayers = {};

  for (const id in players) {
    if (
      id !== socket.id &&
      players[id].playerId &&
      players[id].server === p.server
    ) {
      currentPlayers[id] = players[id];
    }
  }

  socket.emit('currentPlayers', currentPlayers);

  socket.emit(
    'parkedCars',
    Object.values(parkedCars).filter(
      c => c.server === p.server
    )
  );

  socket.emit(
    'currentItems',
    Object.values(droppedItems).filter(
      it => it.server === p.server
    )
  );

  sendLeaderboardTo(socket, computeRanking());

  if (first) {
    socket.to(roomOf(p)).emit(
      'newPlayer',
      socket.id
    );

    socket.to(roomOf(p)).emit(
      'systemMessage',
      name + ' وارد بازی شد'
    );
  }

  return true;
}

// ======================================================
// HTTP
// ======================================================

app.get('/servers', (req, res) =>
  res.json({ list: serversInfo() })
);

app.get('/', (req, res) =>
  res.send('Drive City server is running ✅')
);

app.get('/checkBan/:playerId', (req, res) => {
  const playerId = String(
    req.params.playerId || ''
  ).trim();

  if (!playerId) {
    return res.json({ banned: false });
  }

  const ban = isBanned(playerId);

  if (ban) {
    return res.json({
      banned: true,
      until: ban.until,
      reason: ban.reason || ''
    });
  }

  res.json({ banned: false });
});

// ======================================================
// Socket.IO
// ======================================================

io.on('connection', socket => {

  // ---------- بررسی نسخه ----------
  const clientVersion = String(
    (socket.handshake.auth &&
      socket.handshake.auth.version) || ''
  );

  socket.gameVersion = clientVersion;

  if (
    ENFORCE_VERSION &&
    clientVersion !== ALLOWED_VERSION
  ) {
    socket.emit('versionBlocked', {
      allowed: ALLOWED_VERSION
    });

    setTimeout(
      () => socket.disconnect(true),
      1500
    );

    return;
  }

  players[socket.id] = {
    id: socket.id,
    playerId: null,
    name: 'ناشناس',
    hasBlueTick: false,
    x: 0,
    y: 0,
    z: 0,
    rotation: 0,
    vehicleType: 'walking',
    vehicleColor: 'white',
    suspF: 0,
    suspR: 0,
    rideOwner: '',
    rideType: '',
    passengerCount: 0,
    skin: 'boy',
    signal: '',
    phone: '',
    server: null,
    lastSeen: Date.now(),
    lastDropAt: 0
  };

  // ---------- سرورها ----------
  socket.on('getServers', () => {
    socket.emit('serversList', {
      list: serversInfo()
    });
  });

  // ---------- اکانت ----------
  socket.on('accountLogin', data => {
    if (!data) return;

    const username = String(
      data.username || ''
    ).trim().slice(0, 15);

    const password = String(data.password || '');

    if (username.length < 2) {
      return socket.emit(
        'accountError',
        'نام کاربری خیلی کوتاهه'
      );
    }

    if (password.length < 4 || password.length > 64) {
      return socket.emit(
        'accountError',
        'رمز باید حداقل ۴ حرف باشه'
      );
    }

    let user = usersDB[username];

    if (user) {
      if (!checkPassword(user, password)) {
        return socket.emit(
          'accountError',
          'رمز عبور اشتباه است!'
        );
      }
    } else {
      const salt = crypto.randomBytes(16).toString('hex');

      user = usersDB[username] = {
        salt,
        hash: hashPassword(password, salt),
        playerId: newPlayerId(),
        createdAt: Date.now()
      };

      saveUsers();
    }

    socket.emit('accountSuccess', {
      username,
      playerId: user.playerId
    });

    registerPlayer(
      socket,
      user.playerId,
      username,
      false,
      data.server
    );
  });

  socket.on('setPlayerInfo', data => {
    if (!players[socket.id] || !data) return;

    const playerId = String(
      data.id || ''
    ).slice(0, 16);

    const name = String(
      data.name || 'ناشناس'
    ).slice(0, 15);

    if (!playerId) return;

    registerPlayer(
      socket,
      playerId,
      name,
      !data.keepLocal,
      data.server
    );
  });

  // ---------- سکه ----------
  socket.on('syncCoins', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    if (isInfiniteCoins(p.playerId)) {
      if (playersDB[p.playerId]) {
        playersDB[p.playerId].coins = INFINITE_COINS;
      }

      socket.emit('updateCoins', {
        coins: INFINITE_COINS
      });

      return;
    }

    if (Date.now() < (p.syncLockUntil || 0)) return;

    const newCoins = parseInt(data.coins);

    if (isNaN(newCoins) || newCoins < 0) return;

    if (playersDB[p.playerId]) {
      playersDB[p.playerId].coins = newCoins;
      savePlayersDB();
    }
  });

  socket.on('syncDiamonds', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    if (Date.now() < (p.syncLockUntil || 0)) return;

    const newDiamonds = parseInt(data.diamonds);

    if (isNaN(newDiamonds) || newDiamonds < 0) return;

    if (playersDB[p.playerId]) {
      playersDB[p.playerId].diamonds = newDiamonds;
      savePlayersDB();
    }
  });

  // ---------- کد هدیه ----------
  socket.on('redeemGift', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    const now = Date.now();

    if (now - (p.lastGiftAt || 0) < 1000) return;

    p.lastGiftAt = now;

    const code = String(
      data.code || ''
    ).trim().slice(0, 64);

    const fail = message =>
      socket.emit('giftResult', {
        success: false,
        message
      });

    if (!code) {
      return fail('⚠️ کد را وارد کن');
    }

    const rec = playersDB[p.playerId];

    if (!rec) {
      return fail('❌ خطا، دوباره وارد شو');
    }

    rec.usedGifts = Array.isArray(rec.usedGifts)
      ? rec.usedGifts
      : [];

    if (Array.isArray(data.used)) {
      data.used.slice(0, 200).forEach(c => {
        c = String(c);

        if (
          Object.prototype.hasOwnProperty.call(
            GIFT_CODES,
            c
          ) &&
          !rec.usedGifts.includes(c)
        ) {
          rec.usedGifts.push(c);
        }
      });
    }

    if (
      !Object.prototype.hasOwnProperty.call(
        GIFT_CODES,
        code
      )
    ) {
      savePlayersDB();
      return fail('❌ کد نامعتبر است');
    }

    if (rec.usedGifts.includes(code)) {
      savePlayersDB();
      return fail('❌ این کد قبلاً استفاده شده');
    }

    rec.usedGifts.push(code);
    savePlayersDB();

    socket.emit('giftResult', {
      success: true,
      reward: GIFT_CODES[code],
      code
    });
  });

  // ---------- ماشین پارک‌شده ----------
  socket.on('parkCar', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    const type = String(data.type || '');

    if (!PARKABLE_CARS.includes(type)) return;

    const x = Number(data.x);
    const z = Number(data.z);
    const rot = Number(data.rot);

    if (![x, z, rot].every(Number.isFinite)) return;

    const yy = Number(data.y);

    const y = Number.isFinite(yy)
      ? Math.max(0, Math.min(200, yy))
      : 0;

    const car = {
      ownerId: p.playerId,
      server: p.server,
      type,
      x,
      y,
      z,
      rot,
      color: cleanColor(data.color),
      suspF: cleanSusp(data.suspF),
      suspR: cleanSusp(data.suspR)
    };

    parkedCars[p.playerId] = car;

    socket.to(roomOf(p)).emit('carParked', car);
  });

  // ---------- حرکت ----------
  socket.on('playerMovement', data => {
    const p = players[socket.id];

    if (!p || !data || !p.playerId) return;

    const ban = isBanned(p.playerId);

    if (ban) {
      socket.emit('youAreBanned', {
        until: ban.until,
        reason: ban.reason
      });

      setTimeout(
        () => socket.disconnect(true),
        3000
      );

      return;
    }

    p.x = Number(data.x) || 0;
    p.y = Number(data.y) || 0;
    p.z = Number(data.z) || 0;
    p.rotation = Number(data.rotation) || 0;

    const prevType = p.vehicleType;

    p.vehicleType = String(
      data.vehicleType || 'walking'
    );

    p.vehicleColor = cleanColor(data.vehicleColor);
    p.suspF = cleanSusp(data.suspF);
    p.suspR = cleanSusp(data.suspR);
    p.skin = String(data.skin || 'boy');

    p.signal = ['L', 'R', 'H'].includes(data.signal)
      ? data.signal
      : '';

    p.phone =
      /^(iphone|samsung|xiaomi):(orange|green|blue|white|black|gray)$/
        .test(String(data.phone || ''))
        ? String(data.phone)
        : '';

    if (
      typeof data.name === 'string' &&
      data.name.trim()
    ) {
      p.name = data.name.slice(0, 15);
    }

    p.hasBlueTick = hasTickFor(p.playerId);
    p.lastSeen = Date.now();

    if (
      prevType !== 'walking' &&
      p.vehicleType !== prevType
    ) {
      ejectRiders(p.playerId, {
        x: p.x,
        y: p.y,
        z: p.z
      });
    }

    p.rideOwner = riderOwner[p.playerId] || '';

    const ownerSid = p.rideOwner
      ? playerIdToSocket[p.rideOwner]
      : null;

    p.rideType =
      ownerSid && players[ownerSid]
        ? players[ownerSid].vehicleType
        : '';

    p.passengerCount = countRiders(p.playerId);

    if (
      isDriving(p.vehicleType) &&
      parkedCars[p.playerId]
    ) {
      delete parkedCars[p.playerId];

      socket.to(roomOf(p)).emit(
        'carUnparked',
        { ownerId: p.playerId }
      );
    }

    socket.to(roomOf(p)).emit('playerMoved', {
      id: socket.id,
      playerId: p.playerId,
      name: p.name,
      hasBlueTick: p.hasBlueTick,
      x: p.x,
      y: p.y,
      z: p.z,
      rotation: p.rotation,
      vehicleType: p.vehicleType,
      vehicleColor: p.vehicleColor,
      suspF: p.suspF,
      suspR: p.suspR,
      rideOwner: p.rideOwner,
      rideType: p.rideType,
      passengerCount: p.passengerCount,
      skin: p.skin,
      signal: p.signal,
      phone: p.phone,
      goldName: !!p.goldName
    });
  });

  // ---------- مسافر ماشین دیگران ----------
  socket.on('boardCar', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    const fail = message =>
      socket.emit('boardResult', {
        success: false,
        message
      });

    const ownerId = String(data.ownerId || '');

    if (!ownerId || ownerId === p.playerId) {
      return fail('❌ نامعتبر');
    }

    if (riderOwner[p.playerId]) {
      return fail('❌ الان توی یه ماشین هستی');
    }

    if (p.vehicleType !== 'walking') {
      return fail('❌ اول از وسیله‌ات پیاده شو');
    }

    const osid = playerIdToSocket[ownerId];
    const owner = osid && players[osid];

    if (
      !owner ||
      owner.server !== p.server ||
      owner.vehicleType === 'walking'
    ) {
      return fail('❌ راننده‌ای توی این ماشین نیست');
    }

    if (
      Math.hypot(
        p.x - owner.x,
        p.z - owner.z
      ) > BOARD_DISTANCE ||
      Math.abs(
        (p.y || 0) - (owner.y || 0)
      ) > 6
    ) {
      return fail('❌ خیلی دوری');
    }

    const cap = seatCapOf(owner.vehicleType);

    const seats =
      ridersByOwner[ownerId] ||
      (ridersByOwner[ownerId] = []);

    let seat = seats.indexOf(null);

    if (seat === -1) seat = seats.length;

    if (seat >= cap - 1) {
      return fail('🚫 ظرفیت ماشین پر است');
    }

    seats[seat] = p.playerId;
    riderOwner[p.playerId] = ownerId;

    socket.emit('boardResult', {
      success: true,
      ownerId,
      type: owner.vehicleType,
      seat,
      cap
    });

    io.to(osid).emit('passengerJoined', {
      name: p.name
    });
  });

  socket.on('leaveCar', () => {
    const p = players[socket.id];

    if (p && p.playerId) {
      removeRider(p.playerId);
    }
  });

  // ---------- انتقال سکه ----------
  socket.on('transferCoins', data => {
    if (!data) return;

    const senderP = players[socket.id];

    const fromId = String(data.fromId || '');
    const toId = String(data.toId || '');

    const amount = Math.floor(Number(data.amount));

    if (
      !fromId ||
      !toId ||
      !amount ||
      amount <= 0
    ) {
      return socket.emit('transferResult', {
        success: false,
        message: 'اطلاعات نامعتبر'
      });
    }

    if (fromId === toId) {
      return socket.emit('transferResult', {
        success: false,
        message: 'به خودت؟!'
      });
    }

    if (amount < 100) {
      return socket.emit('transferResult', {
        success: false,
        message: 'حداقل ۱۰۰ سکه'
      });
    }

    if (
      !senderP ||
      senderP.playerId !== fromId
    ) {
      return socket.emit('transferResult', {
        success: false,
        message: 'شناسه فرستنده ناهمخوان'
      });
    }

    const targetSocketId = playerIdToSocket[toId];

    if (
      !targetSocketId ||
      !players[targetSocketId] ||
      players[targetSocketId].server !== senderP.server
    ) {
      return socket.emit('transferResult', {
        success: false,
        message: 'گیرنده آنلاین نیست'
      });
    }

    const senderName =
      senderP.name || data.fromName || 'بازیکن';

    if (
      playersDB[fromId] &&
      !isInfiniteCoins(fromId)
    ) {
      playersDB[fromId].coins =
        (playersDB[fromId].coins || 0) - amount;
    }

    if (
      playersDB[toId] &&
      !isInfiniteCoins(toId)
    ) {
      playersDB[toId].coins =
        (playersDB[toId].coins || 0) + amount;
    }

    savePlayersDB();

    io.to(targetSocketId).emit('receiveCoins', {
      fromId,
      fromName: senderName,
      toId,
      amount
    });

    socket.emit('transferResult', {
      success: true,
      amount,
      toId,
      message: 'انتقال انجام شد'
    });
  });

  // ---------- صندوق ----------
  socket.on('buyChest', () => {
    const p = players[socket.id];

    if (!p || !p.playerId) return;

    const pData = playersDB[p.playerId];

    if (!pData) return;

    const CHEST_COST = 100;

    if (
      (pData.diamonds || 0) < CHEST_COST
    ) {
      return socket.emit('chestError', {
        message: '❌ الماس کافی نداری!'
      });
    }

    pData.diamonds -= CHEST_COST;

    const coinsReward =
      Math.floor(Math.random() * 900) + 100;

    const diamondsReward =
      Math.floor(Math.random() * 90) + 10;

    pData.coins = isInfiniteCoins(p.playerId)
      ? INFINITE_COINS
      : (pData.coins || 0) + coinsReward;

    pData.diamonds += diamondsReward;

    savePlayersDB();

    socket.emit('chestResult', {
      success: true,
      coins: pData.coins,
      diamonds: pData.diamonds,
      coinsReward,
      diamondsReward
    });
  });

  // ---------- انداختن آیتم ----------
  socket.on('dropItem', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    const itemType = String(data.itemType || '');

    if (!ITEM_TYPES.includes(itemType)) return;

    const x = Number(data.x);
    const z = Number(data.z);

    if (
      !Number.isFinite(x) ||
      !Number.isFinite(z)
    ) return;

    const now = Date.now();

    if (now - p.lastDropAt < 100) return;

    p.lastDropAt = now;

    const count = Math.max(
      1,
      Math.min(
        MAX_DROP_PER_CALL,
        Math.floor(Number(data.count)) || 1
      )
    );

    const inv =
      playersDB[p.playerId] &&
      playersDB[p.playerId].inventory;

    if (inv && inv[itemType] > 0) {
      inv[itemType] = Math.max(
        0,
        inv[itemType] - count
      );

      savePlayersDB();
    }

    for (let i = 0; i < count; i++) {
      const ids = Object.keys(droppedItems);

      if (ids.length >= MAX_DROPPED_ITEMS) {
        removeItem(ids[0]);
      }

      const id =
        'item_' +
        now + '_' +
        i + '_' +
        crypto.randomBytes(3).toString('hex');

      const jx = count === 1
        ? 0
        : (Math.random() - 0.5) * 1.5;

      const jz = count === 1
        ? 0
        : (Math.random() - 0.5) * 1.5;

      const item = {
        id,
        type: itemType,
        x: x + jx,
        z: z + jz,
        dropperId: p.playerId,
        createdAt: now,
        server: p.server
      };

      droppedItems[id] = item;

      io.to(roomOf(p)).emit('itemDropped', item);

      setTimeout(
        () => removeItem(id),
        ITEM_LIFETIME_MS
      );
    }
  });

  // ---------- برداشتن آیتم ----------
  socket.on('pickupItem', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    const item = droppedItems[data.id];

    if (!item || item.server !== p.server) return;

    if (
      Math.hypot(
        p.x - item.x,
        p.z - item.z
      ) > 10
    ) return;

    removeItem(
      item.id,
      p.playerId,
      item.type
    );

    const pdb = playersDB[p.playerId];

    if (pdb) {
      pdb.inventory = pdb.inventory || {};

      pdb.inventory[item.type] =
        (pdb.inventory[item.type] || 0) + 1;

      savePlayersDB();
    }

    socket.emit('itemPicked', {
      type: item.type
    });
  });

  // ---------- چت ----------
  socket.on('chatMessage', data => {
    if (
      !data ||
      typeof data.text !== 'string'
    ) return;

    const text = data.text.trim().slice(0, 120);

    if (!text) return;

    const p = players[socket.id];

    const name = String(
      (p && p.name) || data.name || 'ناشناس'
    ).slice(0, 15);

    io.to(roomOf(p)).emit('chatMessage', {
      id: (p && p.playerId) || data.id || socket.id,
      name,
      text,
      hasBlueTick: !!(
        p &&
        p.playerId &&
        hasTickFor(p.playerId)
      ),
      goldName: !!(p && p.goldName),
      time: Date.now()
    });
  });

  // ---------- پلیس ----------
  socket.on('policeGetOnlinePlayers', () => {
    const p = players[socket.id];

    if (!p || !p.playerId) return;

    const list = [];

    for (const sid in players) {
      const target = players[sid];

      if (
        !target.playerId ||
        target.server !== p.server
      ) continue;

      const jail = jailedPlayers[target.playerId];

      const isJailed = !!jail &&
        (jail.until === 0 || Date.now() < jail.until);

      list.push({
        playerId: target.playerId,
        name: target.name,
        hasBlueTick: hasTickFor(target.playerId),
        isMe: target.playerId === p.playerId,
        jailed: isJailed
      });
    }

    socket.emit('policeOnlinePlayersList', {
      list
    });
  });

  socket.on('policeJailPlayer', data => {
    const p = players[socket.id];

    if (
      !p ||
      p.skin !== 'police' ||
      !data
    ) return;

    const targetId = String(data.targetId || '');

    const minutes =
      Number(data.durationMinutes) || 3;

    if (!targetId) return;

    const until =
      Date.now() + minutes * 60 * 1000;

    jailedPlayers[targetId] = { until };

    saveJails();

    const targetSocketId =
      playerIdToSocket[targetId];

    if (targetSocketId) {
      io.to(targetSocketId).emit('youAreJailed', {
        until,
        jailPos: {
          x: -80,
          z: -38
        }
      });

      socket.emit('policeJailResult', {
        success: true,
        message: '✅ بازیکن زندانی شد'
      });
    } else {
      socket.emit('policeJailResult', {
        success: false,
        message: '❌ بازیکن آنلاین نیست'
      });
    }
  });

  socket.on('checkJailStatus', () => {
    const p = players[socket.id];

    if (!p || !p.playerId) return;

    const jail = jailedPlayers[p.playerId];

    if (
      jail &&
      (jail.until === 0 || Date.now() < jail.until)
    ) {
      socket.emit('youAreJailed', {
        until: jail.until,
        jailPos: {
          x: -80,
          z: -38
        }
      });
    }
  });

  socket.on('getGoldStatus', () => {
    const p = players[socket.id];

    if (p && p.playerId) {
      p.goldName = goldActive(p.playerId);

      sendGoldStatus(socket, p.playerId);
    }
  });

  // ---------- پنل طلایی ----------
  socket.on('setGoldEnabled', data => {
    const p = players[socket.id];

    if (!p || !p.playerId || !data) return;

    if (!hasGoldPanel(p.playerId)) return;

    const rec = playersDB[p.playerId];

    if (!rec) return;

    rec.goldEnabled = !!data.enabled;

    savePlayersDB();

    p.goldName = goldActive(p.playerId);

    sendGoldStatus(socket, p.playerId);
  });

  socket.on('disconnect', () =>
    removePlayer(socket.id)
  );
});

// ======================================================
// پاکسازی
// ======================================================

setInterval(() => {
  const now = Date.now();

  for (const id in players) {
    if (
      now - players[id].lastSeen > 120000
    ) {
      removePlayer(id);
    }
  }

  for (const sid in players) {
    const pl = players[sid];

    if (!pl.playerId) continue;

    const active = goldActive(pl.playerId);
    const owned = hasGoldPanel(pl.playerId);

    if (
      active !== !!pl.goldName ||
      owned !== pl.goldOwned
    ) {
      pl.goldName = active;
      pl.goldOwned = owned;

      const sock = io.sockets.sockets.get(sid);

      if (sock) {
        sendGoldStatus(sock, pl.playerId);
      }
    }
  }

  let jailChanged = false;

  for (const pid in jailedPlayers) {
    if (
      jailedPlayers[pid].until !== 0 &&
      now >= jailedPlayers[pid].until
    ) {
      delete jailedPlayers[pid];

      jailChanged = true;

      const sid = playerIdToSocket[pid];

      if (sid) {
        io.to(sid).emit('youAreFreed');
      }
    }
  }

  if (jailChanged) saveJails();

}, 30000);

// ======================================================
// راه‌اندازی سرور
// ======================================================

(async () => {
  await initStorage();

  bans = await loadBlob('bans', {});
  playersDB = await loadBlob('players', {});
  jailedPlayers = await loadBlob('jail', {});
  usersDB = await loadBlob('users', {});

  for (const pid of PERMANENT_BANS) {
    bans[pid] = {
      until: 0,
      reason: PERMANENT_BAN_REASON,
      bannedAt:
        (bans[pid] && bans[pid].bannedAt) ||
        Date.now()
    };
  }

  for (const pid in playersDB) {
    if (!hasTickFor(pid)) {
      playersDB[pid].hasBlueTick = false;
    }

    if (!hasGoldPanel(pid)) {
      delete playersDB[pid].goldName;
    }
  }

  for (const pid of BLUE_TICK_IDS) {
    if (playersDB[pid]) {
      playersDB[pid].hasBlueTick = true;
    }
  }

  for (const pid of INFINITE_COINS_IDS) {
    if (playersDB[pid]) {
      playersDB[pid].coins = INFINITE_COINS;
    }
  }

  saveBans = makeSaver('bans', () => bans);
  savePlayersDB = makeSaver('players', () => playersDB);
  saveJails = makeSaver('jail', () => jailedPlayers);
  saveUsers = makeSaver('users', () => usersDB);

  saveBans();
  savePlayersDB();
  saveJails();
  saveUsers();

  console.log(
    '📦 بازیکن‌ها:',
    Object.keys(playersDB).length,
    '| اکانت‌ها:',
    Object.keys(usersDB).length
  );

  console.log(
    '🚫 بن دائمی:',
    PERMANENT_BANS.join(', '),
    '| ✅ تیک آبی:',
    BLUE_TICK_IDS.join(', '),
    '| ✨ پنل طلایی:',
    GOLD_PANEL_IDS.join(', '),
    '| ♾️ سکه:',
    INFINITE_COINS_IDS.join(', ')
  );

  console.log('🎮 نسخه مجاز:', ALLOWED_VERSION);
  console.log('🔒 مسدودسازی نسخه‌ها:', ENFORCE_VERSION);
  console.log('🌐 سرورها:', SERVERS.map(s => s.name).join(' | '));

  server.listen(PORT, '0.0.0.0', () => {
    console.log('🚀 Drive City on port', PORT);
  });

})().catch(e => {
  console.error(
    '❌ راه‌اندازی ناموفق (سرور عمداً بالا نمیاد تا دیتا پاک نشه):',
    e
  );

  process.exit(1);
});
