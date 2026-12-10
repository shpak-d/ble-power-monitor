# ble-power-monitor

Простий окремий Python-сервіс для перевірки моніторингу електропостачання через
ESP32-C3 iBeacon. Працює на Linux із BlueZ, записує історію в SQLite та надсилає
повідомлення українською в **окремий тестовий Telegram-бот**.
Репозиторій і код існуючого `server-power-monitor` не використовуються та не змінюються.

## Як це працює

| Модуль | Призначення |
| --- | --- |
| `power_monitor.py` | Незалежний автомат ON / OFF / UNKNOWN; без сторонніх бібліотек, I/O і Telegram |
| `ble_monitor.py` | Bleak detection_callback, захист від кешованих callbacks, контроль D-Bus, RSSI-буфер і симуляція |
| `database.py` | SQLite WAL, транзакції, періоди станів, відключення та постійна черга доставок |
| `telegram_bot.py` | Невеликий async HTTP-клієнт Bot API, команди, inline-меню та доставка черги |
| `config.py` | Читання `.env` та перевірка параметрів без виведення токена |
| `main.py` | Запуск компонентів в одному asyncio-циклі та коректна зупинка |
| `healthcheck.py` | Перевірка основного циклу та запису даних |

BLE callback лише оновлює стан і обмежений буфер у пам'яті. Зміни стану передаються
в окремий async-обробник. SQLite працює через `asyncio.to_thread`; повільний Telegram
не блокує приймання пакетів. Окремих брокерів, вебсервера та фреймворку бота немає.

За замовчуванням ON підтверджується трьома свіжими повідомленнями протягом 15 секунд.
OFF визначається після 45 секунд без сигналу за працездатного сканера.
Початкове спостереження без сигналу триває щонайменше 60 секунд.
Після помилки Bluetooth стан стає UNKNOWN; після відновлення сканера визначення
починається повторно з таким самим періодом спостереження.

Маячок перевіряється в стандартному `BleakScanner.detection_callback` за MAC,
Apple Manufacturer ID `0x004C`, iBeacon prefix `02 15`, UUID, Major і Minor.
Зараховані callbacks мають інтервал щонайменше 0,3 секунди. Ідентичний iBeacon
payload у різних рекламних спостереженнях є нормальним і не відкидається.
**Один callback не дорівнює одному фізичному BLE-пакету.** Значення в `/debug`
є кількістю зарахованих спостережень, а не виміром швидкості радіопакетів.

`GetManagedObjects` використовується для пошуку адаптера; кешовані пристрої з нього
не передаються в автомат станів. Bleak може викликати callback і на зміну
`Connected` чи іншої службової властивості, підставивши старі ManufacturerData.
Тому D-Bus-спостерігач додатково позначає **лише факт живого оновлення** RSSI,
TxPower або рекламних властивостей потрібного пристрою. Він не декодує маячок
і не замінює callback-приймач. Таке оновлення дозволяє зарахувати щонайбільше один
callback, отриманий не більш ніж за 2 секунди до/після нього; порядок доставки
двома D-Bus-з'єднаннями може відрізнятися. Саме оновлення без callback не змінює
стан. Старі callbacks після відновлення сканера та службові зміни без радіоданих
ігноруються. Попередній окремий приймач лише ManufacturerData видалено:
RSSI-only оновлення тепер теж підтверджують актуальний callback.

Тайм-аути й тривалості поточного стану використовують monotonic; історія — UTC.
Час OFF приблизно прив'язаний до останнього пакета, ON — до першого пакета серії
підтвердження. Час підтвердження зберігається окремо. Сервіс не знає точного моменту
фізичного вимкнення розетки.

## Встановлення на Linux Mint 22.3

Потрібні Docker Engine із Compose v2, Git і активний системний BlueZ на хості.
Docker встановіть за [офіційною інструкцією для Ubuntu / похідних дистрибутивів](https://docs.docker.com/engine/install/ubuntu/),
враховуючи базовий Ubuntu-реліз Linux Mint. Для фізичного Bluetooth Python на хості
не потрібен; для запуску без контейнера потрібен Python 3.11+.

```bash
sudo apt update
sudo apt install -y git bluez
systemctl is-active bluetooth
docker compose version
git clone https://github.com/shpak-d/ble-power-monitor.git
cd ble-power-monitor
cp .env.example .env
mkdir -p backups
chmod 700 backups
sudo mkdir -p data
sudo chown -R root:root data
sudo chmod 700 data
chmod 600 .env
```

Адаптер CSR8510A10 з MAC `00:1A:7D:DA:71:13` має бути вже увімкнений на хості.
Не вимикайте його й не перезапускайте Bluetooth заради цього сервісу: він спільний
із Home Assistant. Сервіс не виконує pairing, connect, rfkill або reset адаптера.

`data` має належати UID 0: контейнер працює від root, але `cap_drop: ALL` прибирає
можливість обходити звичайні файлові дозволи через `CAP_DAC_OVERRIDE`.
Тому створений користувачем каталог із режимом 700 спричиняє `PermissionError`
і перезапуски. Команда `chown -R` вище стосується **лише каталогу даних цього
сервісу**, включно з наявними файлами SQLite; історія при цьому не видаляється.
Для rootless Docker/remapped UID власника потрібно узгоджувати окремо.

## Telegram і .env

Створіть **нового тестового** бота через [@BotFather](https://t.me/BotFather).
Обидва отримувачі мають відкрити саме цього бота й натиснути Start.
Заповніть локальний `.env`:

```dotenv
BOT_TOKEN=<токен нового тестового бота>
ADMIN_CHAT_ID=<ID приватного чату адміністратора>
USER_CHAT_ID=<ID другого отримувача>
```

Адміністратор має доступ до `/debug` лише зі свого приватного чату й власного
Telegram-акаунта. Решта команд перевіряють дозволений chat ID. Довільні користувачі
не можуть підписатися через `/start`. Повторювані chat ID об'єднуються.
Не передавайте токен у Git чи командному рядку; редагуйте `.env` локально.

Усі параметри наведено в `.env.example`:

| Параметр | Типове значення / значення |
| --- | --- |
| `TZ` | `Europe/Kyiv`, календарна статистика і час повідомлень |
| `BLE_ADAPTER_MAC` | `00:1A:7D:DA:71:13`, адаптер вибирається за MAC, не за номером hci |
| `BEACON_MAC` | `3C:0F:02:A5:4C:8A`, обов'язкова перевірка в callback |
| `BEACON_UUID` | `b62a7521-48d3-4e91-a683-10c82056e902` |
| `BEACON_MAJOR`, `BEACON_MINOR` | `1`, `1` |
| `POWER_OFF_TIMEOUT_SECONDS` | `45` |
| `POWER_ON_PACKET_COUNT` | `3` |
| `POWER_ON_WINDOW_SECONDS` | `15` |
| `STARTUP_GRACE_SECONDS` | `60` |
| `CHECK_INTERVAL_SECONDS` | `1` |
| `DATABASE_PATH` | `/data/power-monitor.sqlite3` |
| `LOG_LEVEL` | `INFO` |
| `TEST_MODE` | `false`; `true` повністю вимикає реальні BLE та Telegram |
| `SIMULATION_FILE` | `/data/simulation.json` |
| `HEALTH_PATH` | `/tmp/ble-power-monitor-health.json` |
| `SCAN_RETRY_MAX_SECONDS` | `60`, максимальна затримка повторного сканування |
| `TELEGRAM_RETRY_MAX_SECONDS` | `300`, межа backoff; `retry_after` може бути довшим |

Пропуски 13–30 секунд при цих налаштуваннях не створюють OFF. Для штатної роботи
не скорочуйте тайм-аут нижче фактично виміряних пауз приймання (до 13,4 секунди).

## Запуск і діагностика

```bash
docker compose config --quiet
docker compose build
docker compose run --rm ble-power-monitor python main.py --check-config
docker compose up -d
docker compose ps
docker compose logs -f --tail=100
docker compose exec ble-power-monitor python healthcheck.py
```

Команди: `/start`, `/help`, `/status`, `/today`, `/week`, `/month`, `/history`, `/debug`.
Inline-меню: стан, сьогодні, тиждень, місяць, історія. `/debug` показує стан адаптера
та сканера, останнє спостереження, RSSI min/max/avg, кількість спостережень за хвилину,
максимальну паузу, лічильник та безпечний опис останньої помилки, чергу доставок
і uptime. Буфер обмежено 20000 спостереженнями та однією годиною; RSSI береться
із зарахованого callback. Втрата сигналу та відсутність інтернету самі собою
не роблять контейнер unhealthy. Healthcheck перевіряє свіжість основного циклу й
обробника SQLite, а не ON/OFF. Docker ротує логи: 3 файли по 10 MB.

Початкове повідомлення повідомляє UNKNOWN і початок спостереження; наступне —
визначений стан. Це не вигадані події відновлення чи зникнення світла.
Тривалість із невідомим початком показується як «невідомо».

### Доступ до BlueZ через D-Bus

```bash
test -S /run/dbus/system_bus_socket
bluetoothctl list
bluetoothctl show 00:1A:7D:DA:71:13
busctl --system tree org.bluez
docker compose exec -T ble-power-monitor python - <<'PY'
import asyncio
from dbus_fast import BusType
from dbus_fast.aio import MessageBus
async def probe():
    bus = await MessageBus(bus_type=BusType.SYSTEM).connect()
    print("System D-Bus: connected")
    bus.disconnect()
asyncio.run(probe())
PY
```

Сокет хоста монтується в контейнер. `:ro` захищає mount від файлових змін, але
не забороняє D-Bus-запити через сокет. Типова [політика BlueZ](https://github.com/bluez/bluez/blob/master/src/bluetooth.conf)
дозволяє звернення до `org.bluez`; локальні правила хоста можуть бути суворішими.
Перевіряються `GetManagedObjects`, `Properties.GetAll`, підписка на сигнали,
`SetDiscoveryFilter`, `StartDiscovery` та звільнення власного сеансу `StopDiscovery`.
Остання операція звільняє лише сеанс цього клієнта; за [API BlueZ](https://bluez.readthedocs.io/en/latest/adapter-api/)
виявлення спільне між клієнтами.

Compose за замовчуванням запускає UID 0 без capabilities, із `no-new-privileges`
та read-only root filesystem. Це спрощує відповідність облікових даних системному
D-Bus; `privileged`, USB passthrough і host networking не потрібні.

На фізичному Linux Mint 22.3 профіль `docker-default` блокував D-Bus-запити
`Hello` і `GetNameOwner`; у журналі ядра були `apparmor="DENIED"`.
Тому з перевіреного серверного виправлення збережено:

```yaml
security_opt:
  - no-new-privileges:true
  - apparmor:unconfined
```

`apparmor:unconfined` вимикає саме AppArmor-обмеження цього контейнера, тобто
прибирає один шар захисту. `cap_drop: ALL`, read-only filesystem, tmpfs, мережа
Compose та відсутність privileged/USB passthrough залишаються незмінними.
Контейнер має доступ до API системного D-Bus, дозволених політиками хоста.
Власний вузький AppArmor-профіль може бути окремим майбутнім поліпшенням, але його
потрібно перевіряти з BlueZ і Home Assistant; цей проєкт не встановлює профілі хоста.
Для діагностики блокувань: `sudo journalctl -k --since '-10 min' | rg -i 'apparmor|denied'`
(якщо `rg` не встановлено, використайте `grep -Ei`).

Rootless Docker/user namespace remapping потребують окремого узгодження UID та
політик хоста: [документація Bleak](https://bleak.readthedocs.io/en/latest/backends/linux.html#d-bus-authentication).
Не додавайте глобальних дозволів D-Bus і не вимикайте захист хоста навмання.
Змінювати політики вже працюючого сервера слід лише після перевірки конкретного
`AccessDenied`, узгодивши це з роботою Home Assistant.

## Перезапуск, доставка та статистика

Перехід, поточний стан та повідомлення для отримувачів записуються в одній
транзакції SQLite. Кожна доставка має власні attempts, next_attempt і delivered_at.
Для кожного отримувача надсилається лише найстаріше недоставлене повідомлення;
помилка одного отримувача не скасовує доставку іншому. HTTP 429 враховує
`retry_after`, решта помилок — обмежений exponential backoff. Недоставлені повідомлення
зберігаються до успішної доставки, включно з помилками на кшталт блокування бота.
Виправте доступ отримувача; стан черги доступний через `/debug`.

Після запуску база завантажується, попередній підтверджений період закривається
на останньому збереженому heartbeat (раз на 5 секунд), а прогалина позначається
UNKNOWN. Поточний стан визначається заново. Відкрите відключення зберігає один ID
через перезапуски; прогалини не створюють повторних відключень. Його справжня
тривалість після UNKNOWN не вважається відомою. Заборонено запускати два екземпляри
на одній базі — це перевіряється файловим блокуванням.

У статистиці ON/OFF/UNKNOWN — лише час, охоплений спостереженнями з бази.
Періоди обрізаються до меж місцевого дня, календарного тижня (понеділок) чи місяця,
включно з переходом літнього часу. Кількість — унікальні відключення, що мають
OFF-спостереження всередині періоду. Найдовше — безперервно спостережений OFF у
межах вибраного періоду. Середнє — повна тривалість відключень, завершених у періоді,
для яких відомі обидві межі й не було UNKNOWN. Час до першого встановлення сервісу
не включається в статистику.

Telegram не гарантує exactly-once: якщо сервер прийняв повідомлення, а відповідь
загубилась або процес упав до запису delivered_at, повторна доставка можлива.
Локально одна подія з тим самим event_id записується один раз.

## Тести та симуляція

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
```

Тести не звертаються до фізичного Bluetooth чи реального Telegram API.
GitHub Actions перевіряє Python 3.11–3.13, Compose, Docker build та запуск симуляції.

Для ручної симуляції на Linux-хості можна використати той самий Compose, змінивши
в `.env` `TEST_MODE=true`. База автоматично отримає суфікс `.test`, наприклад
`/data/power-monitor.test.sqlite3`. Навіть заданий справжній BOT_TOKEN не активує
мережу в TEST_MODE. Telegram-команди перевіряються автоматичними тестами;
під час симуляції повідомлення друкуються в лог і позначаються як доставлені
лише в тестовій базі. Реальний сканер у цьому режимі не запускається.

```bash
printf '%s\n' '{"present":true,"bluetooth":true,"rssi":-82}' | sudo tee data/simulation.json >/dev/null
docker compose up -d --force-recreate
# Імітація зникнення реклами; через 45 секунд очікується OFF:
printf '%s\n' '{"present":false,"bluetooth":true}' | sudo tee data/simulation.json >/dev/null
# Імітація несправності Bluetooth — UNKNOWN:
printf '%s\n' '{"present":false,"bluetooth":false}' | sudo tee data/simulation.json >/dev/null
# Відновлення:
printf '%s\n' '{"present":true,"bluetooth":true}' | sudo tee data/simulation.json >/dev/null
docker compose logs -f
```

Якщо Docker/BlueZ відсутні (наприклад Windows), симуляцію можна запустити напряму:
у `.env` задайте `TEST_MODE=true`, `DATABASE_PATH=./data/power-monitor.sqlite3`,
`SIMULATION_FILE=./data/simulation.json`, `HEALTH_PATH=./data/health.json`.
`python main.py --run-seconds 70` зупиниться автоматично. Не копіюйте тестову базу
в робочу. Для повернення до BLE змініть `TEST_MODE=false` і відтворіть контейнер.

## Оновлення та резервна копія

SQLite у режимі WAL не слід копіювати звичайним `cp` під час запису. Використовуйте
online backup API; каталог `./backups` створіть заздалегідь:

```bash
docker compose exec -T ble-power-monitor python -c \
  'import os,sqlite3; s=sqlite3.connect(os.environ["DATABASE_PATH"]); d=sqlite3.connect("/data/backup.sqlite3"); s.backup(d); d.close(); s.close()'
sudo cp data/backup.sqlite3 "backups/power-$(date +%Y%m%d-%H%M%S).sqlite3"
```

Спочатку зробіть таку копію працюючої бази. Далі, з каталогу репозиторію:

```bash
git status --short
# Якщо є локальні зміни, збережіть і перегляньте їх перед перемиканням гілки.
git fetch origin
git switch main
git merge --ff-only origin/main
docker compose config --quiet
docker compose build
docker compose up -d --no-deps ble-power-monitor
docker compose ps
docker compose logs --tail=100 ble-power-monitor
docker compose exec -T ble-power-monitor python healthcheck.py
```

Виконуйте команди послідовно й зупиніться, якщо будь-яка завершилася помилкою.
Із серверної гілки `fix/ble-callback` можна перейти на `main` після інтеграції
виправлень; `git merge --ff-only` не перезаписує розбіжності мовчки. Наявні `.env`
і `data` залишаються на місці, схема SQLite не змінюється. На сервері без
виправлених прав спочатку застосуйте `chown`/`chmod` з інструкції встановлення.
Ці команди перебудовують та відтворюють лише `ble-power-monitor`; Home Assistant
і Bluetooth-адаптер не перезапускаються. Не використовуйте `down -v`, `git clean`
або видалення SQLite для оновлення.

Для відновлення зупиніть контейнер; перемістіть поточну базу **разом із** `-wal`
і `-shm` у резервний каталог; покладіть копію на DATABASE_PATH та запустіть контейнер.
`.env` резервуйте окремо в захищеному місці. Репозиторій не містить токенів, `.env`,
історії, баз даних, локальних інструментів чи віртуального середовища.

## Типові проблеми й перевірка на сервері

- UNKNOWN + unavailable: перевірте MAC адаптера, системний D-Bus, Powered і локальні
  дозволи. `/debug` показує останню безпечну причину, а логи — операцію на кшталт
  `GetNameOwner`/`GetAll`. Для `AccessDenied` перевірте також AppArmor у журналі ядра.
- Перезапуски з PermissionError: перевірте `sudo ls -ld data` та власника файлів
  SQLite. Для поточного Compose потрібні `root:root` і режим каталогу 700.
- Сканер працює, але немає пакетів: звірте UUID/Major/Minor та живлення ESP32;
  перевірте RSSI. Розташуйте приймач ближче, якщо сигнал нестабільний.
- Telegram мовчить: перевірте токен **тестового** бота, обидва Start, chat ID,
  інтернет і `/debug`. Переконайтеся, що `TEST_MODE=false`.
- Unhealthy: перевірте доступність диска, права на `/data`, вільне місце та логи.
  Docker healthcheck сам не перезапускає unhealthy-контейнери; restart policy
  спрацьовує при завершенні процесу.
- Старі повідомлення після відновлення інтернету очікувані: черга зберігає порядок.

За звітом оператора від 10.12.2026, серверне виправлення `acfb423` перевірено
на HP ProBook 450 G0 / Linux Mint 22.3. ESP32 фізично вимикали приблизно на дві
хвилини: зафіксовано OFF о 16:59:44, ON о 17:01:47 і тривалість 2 хв 3 с.
Обидва сповіщення отримано, історія працює, помилок сканування та черги не було.
Після переходу на callback спостерігалося 14 повідомлень за хвилину, максимальна
пауза 15,6 с та середній RSSI −86,9 dBm. До виправлення обмеження лише
ManufacturerData давало паузи 272,2 с і хибний OFF.

Це результати перевірки серверної гілки, а не гарантія для будь-яких умов приймання.
Довготривалий тест і повторна фізична перевірка додаткового захисту свіжості
callbacks ще потрібні. На HP ProBook / Linux Mint перевірте приймання реклами, роботу разом із
Home Assistant і керування LED-стрічкою. Потім вимкніть лише живлення маячка більше
ніж на 45 секунд, поверніть його, перевірте 3 спостереження, одну пару повідомлень, історію
та `/debug`. Перезапустіть лише тестовий контейнер під час OFF та перевірте UNKNOWN
у прогалині. Перевірте роботу без інтернету, подальшу доставку обом отримувачам,
healthcheck під час OFF і відновлення SQLite з резервної копії. Для збою сканера
використовуйте симуляцію: не вимикайте спільний Bluetooth і Home Assistant.

## Майбутня інтеграція з server-power-monitor

Імпортуйте `PowerMonitor` і `State` з `power_monitor.py`. Викликайте
`scanner_health(healthy, monotonic, utc)`, `packet(monotonic, utc, sequence)` та
`tick(monotonic, utc)` зі свого asyncio-циклу. Кожен метод повертає `Transition`
або `None`; відправляйте події у вже наявні сховище й систему сповіщень.
`sequence` має зростати лише для нових зарахованих спостережень. Для перевірки OFF
спочатку перевіряйте працездатність джерела, як це робить `Service.tick`.

BLE-приймач і діагностику можна використати окремо, передавши callback-и
`on_packet`/`on_health` у `BLEMonitor`. `main.py` і тестовий Telegram-клієнт
переносити не обов'язково. Узгодьте формат подій і схему БД окремою зміною після
тестів цього репозиторію; автоматичної міграції існуючого бота тут немає.

BLE не може надійно розрізнити відсутність електроенергії, несправний ESP32 і
радіоперешкоди. OFF — результат спостереження, а не вимір напруги. Для важливих
рішень потрібне незалежне джерело підтвердження. Реальний момент переходу може
відрізнятися від оцінки; повідомлення про OFF затримане щонайменше на тайм-аут.

API Bleak/BlueZ не надає апаратної мітки часу кожного радіопакета. Захист свіжості
відкидає кешові знімки та callbacks без живого джерела, але не доводить надходження
окремого фізичного пакета. Якщо доставка між двома D-Bus-з'єднаннями затримається
більш ніж на 2 секунди, спостереження буде відкинуто консервативно. Перевірте
діагностику під реальним навантаженням; тайм-аут 45 секунд тут не змінюється.
