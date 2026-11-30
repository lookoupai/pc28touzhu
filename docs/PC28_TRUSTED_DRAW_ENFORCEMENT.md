# PC28 Simulator signal enforcement

The platform-side portion pairs with AITradingSimulator's trusted-draw exporter. It is deliberately opt-in. Add this line to the platform's shared .env only after the Simulator head has been independently seeded and the known issue 9000100 has been quarantined:

    PC28_TRUSTED_SIMULATOR_EXECUTION=true

Restart the platform API, source sync, auto-trigger, settlement, and Telegram executor under the usual coordinated SQLite writer-maintenance procedure. The flag is read by all these processes. Keep the executor stopped until current-issue export and source import have been checked.

For PC28 signals whose source type is ai_trading_simulator_export, strict mode:

- selects only the immediate next issue from a fresh verified draw clock for scheduled and condition-triggered rules;
- skips dispatch of a higher-numbered stale signal without adding it to the temporary miscounted-clock retry queue;
- expires an old simulator job before returning it from executor pull;
- checks again in the executor's pre-send claim validation. If the draw clock is temporarily unavailable, the claim is returned to pending and no message is sent; if the issue is drawn or obsolete, the job is expired and its progression event is reconciled.

Signal state quarantined is permanent and excluded from latest-ready queries. The quarantine maintenance command archives the matching raw payload, blocks normalization from recreating it, preserves delivery evidence and refuses jobs/attempts in sending, unconfirmed, delivered, or rejected states. No delivery history or live user rule needs to be deleted or reset.

Before enabling the flag, verify there is one current trusted clock from the Simulator and the platform clock confirms a continuous issue/result pair from independent feeds against the official timestamp sequence. JND is preferred; Feiji can corroborate issue/result without relying on its display timezone. With the flag off, existing integrations continue to use their present validation behavior. The change is limited to PC28; other source types and lottery types are not gated by this Simulator-specific policy.
