# Внешний крон для Reposter

## Зачем

Планировщик GitHub (`on.schedule`) работает best-effort: под нагрузкой он
задерживает запуски на часы и молча выбрасывает их. Замер на этом репо за 30 дней:

| Метрика | Значение |
|---|---|
| Ожидалось запусков (4/день) | 120 |
| Реально стартовало | 47 |
| Попало в окно 08:00-23:00 МСК | 31 (26% плана) |
| Дней без единой публикации | 7 из 30 |

Запуски по `workflow_dispatch` событийные: они не стоят в очереди планировщика,
создаются сразу и не теряются. Поэтому расписание будит внешний сервис,
а `schedule` в reposter.yml оставлен только как резерв (минута 23).

Блок `concurrency: group: reposter` не даёт прогонам накладываться и делать дубли.

## Шаг 1. Узкий токен

Токен хранится у стороннего сервиса, поэтому права минимальные.

GitHub -> Settings -> Developer settings -> Fine-grained tokens -> Generate new token

| Поле | Значение |
|---|---|
| Name | cron-trigger-brand-rnd |
| Expiration | 90 days |
| Repository access | Only select repositories -> Brand_rnd |
| Repository permissions | Actions: Read and write |
| Остальное | No access |

Такой токен умеет только запускать workflow: не читает код, не меняет файлы,
не трогает Secrets. Старые засвеченные токены отозвать.

## Шаг 2. cron-job.org (рекомендуется, без кода)

Регистрация -> Create cronjob.

URL:

    https://api.github.com/repos/Mazemc1/Brand_rnd/actions/workflows/reposter.yml/dispatches

Schedule: минута 7, часы 9, 12, 15, 18, все дни, часовой пояс Europe/Moscow.

Method: POST

Headers:

    Authorization: Bearer НОВЫЙ_ТОКЕН
    Accept: application/vnd.github+json
    Content-Type: application/json
    User-Agent: cron-job-org

Body (raw):

    {"ref":"main"}

Timeout: 30 s.

Успех = HTTP 204 No Content (тела ответа нет, это нормально).
Проверить кнопкой Run now, в истории должен быть статус 204.

## Шаг 3. Альтернатива: Cloudflare Worker

Если не хочется отдавать токен третьему сервису.

worker.js:

    export default {
      async scheduled(event, env, ctx) {
        const res = await fetch(
          "https://api.github.com/repos/Mazemc1/Brand_rnd/actions/workflows/reposter.yml/dispatches",
          {
            method: "POST",
            headers: {
              "Authorization": `Bearer ${env.GH_PAT}`,
              "Accept": "application/vnd.github+json",
              "Content-Type": "application/json",
              "User-Agent": "cf-reposter-cron"
            },
            body: JSON.stringify({ ref: "main" })
          }
        );
        console.log("dispatch:", res.status);
        if (res.status !== 204) console.error(await res.text());
      }
    };

wrangler.toml:

    name = "brand-reposter-cron"
    main = "worker.js"
    compatibility_date = "2026-12-01"

    [triggers]
    crons = ["7 6,9,12,15 * * *"]

ВАЖНО: Cloudflare считает в UTC. Москва = UTC+3 без переходов,
поэтому 9/12/15/18 МСК -> 6,9,12,15 UTC.

Деплой:

    wrangler deploy
    wrangler secret put GH_PAT

## Как проверить, что работает

Actions -> Reposter: через сутки должны быть запуски с типом workflow_dispatch
в 9:07, 12:07, 15:07, 18:07 МСК.

Если в истории только schedule — внешний крон не стучится.
Ожидаемый результат: 4 слота в день вместо 1.1 и ноль дней тишины.

## Ночной гейт

Публикация разрешена только 08:00-23:00 МСК. Запуск вне окна завершается
успешно (success), но в логе пишет:

    🌙 HH:MM МСК — ночь, публикация пропущена (окно 08:00-23:00)

Это не ошибка. Расписание 9/12/15/18 в окно укладывается.
