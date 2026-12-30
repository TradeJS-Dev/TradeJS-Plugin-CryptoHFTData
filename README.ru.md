# CryptoHFTData для TradeJS и Codex

[English](README.md) · [Маркетплейс](https://tradejs.dev/marketplace/cryptohftdata) · [Архив по Bybit](https://www.cryptohftdata.com/exchanges/bybit)

Плагин показывает историю открытого интереса, сделок, ликвидаций, цен и ставок фандинга по бессрочным USDT-контрактам Bybit. Для открытого архива ключ не нужен. Сделок на бирже плагин не совершает.

> **[Риски торговли](https://docs.tradejs.dev/ru/introduction/trading-risks)**
>
> Данные и примеры не являются инвестиционными рекомендациями. Задержки и пропуски в данных могут повлиять на торговые решения и привести к убыткам.

## Подключение к TradeJS

Используйте Node.js 24 и версию TradeJS с поддержкой дискретных данных в `dataProviders`. Установите `npm install --save-exact @tradejs/plugin-cryptohftdata`. В `tradejs.config.ts` добавьте имя пакета к существующему списку.

```ts
dataProviders: ['@tradejs/plugin-cryptohftdata'];
```

Регистрация оставляет правила торговли прежними. Импорт двух часов в локальную базу с 11:00 до 13:00 UTC 2 сентября 2026 года можно проверить так.

```sh
yarn exec tradejs data:backfill --dataset cryptohftdata.openInterest --subjects BTCUSDT --from 1788346800000 --to 1788354000000 --maxRequests 4
yarn exec tradejs data:coverage --dataset cryptohftdata.openInterest --subjects BTCUSDT --from 1788346800000 --to 1788354000000
```

В `cryptohftdata.openInterest` поля `openInterest` и `change1h` измеряются в базовом активе. Поле `changePct1h` показывает изменение в процентах. Для каждой границы берётся последнее однозначное обновление за предыдущие 15 минут. Время события и время получения у сборщика должны попадать в этот интервал. Данные в TradeJS и файлы архива могли стать доступны позже. При отсутствии точки за час до решения изменение остаётся неизвестным. Пропуски не заполняются.

Остальные наборы — `cryptohftdata.markPrice`, `cryptohftdata.trades`, `cryptohftdata.liquidations`, `cryptohftdata.ticker`. Ставка фандинга индикативная. Суммы ликвидаций отражают опубликованные цену и количество. У сделок показана сторона агрессора. Объёмы тикера относятся к скользящему окну. Версии схемы и расчёта равны 1, параметры пусты. Все пять наборов доступны в режиме наблюдения.

На одно задание приходится до 240 часовых файлов. Ограничения на файл — 16 МиБ при скачивании, 64 МиБ после внешнего сжатия, 96 МиБ данных групп Parquet и 600 000 строк. Интервалы без записей не засчитываются в покрытие. Учитывайте [условия и лимиты источника](https://www.cryptohftdata.com/docs/rest-introduction).

## Подключение к Codex

Установите [uv](https://docs.astral.sh/uv/) и выполните команды из корня репозитория.

```sh
codex plugin marketplace add "$PWD"
codex plugin add cryptohftdata@tradejs-cryptohftdata
```

В новой задаче попросите показать изменение OI BTCUSDT за час к 13:00 UTC 2 сентября 2026 года. Инструменты `bybit_oi` и `bybit_oi_events` проверяют точки OI и задержку на 15 минут. `bybit_hour` показывает сводку за час. `bybit_coverage` проверяет наличие локальных файлов. Кэш хранится в `~/.local/share/cryptohftdata/cache`. Для чтения только локальных файлов задайте `cache_only=true`. Дополнительный архив задаётся через `CRYPTOHFTDATA_ARCHIVE`, укажите каталог, содержащий папку `bybit`.

Пакет распространяется по лицензии MIT. Рыночные данные подчиняются условиям источника.
