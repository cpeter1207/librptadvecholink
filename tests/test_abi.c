/* SPDX-License-Identifier: GPL-2.0-or-later */
/** @file @brief Installed descriptor lifecycle and layout smoke check. */
#include "rptadv_echolink.h"
#include <assert.h>
#include <string.h>

_Static_assert(sizeof(struct rptadv_echolink_exchange_receipt) == 32, "checked timing receipt");
_Static_assert(offsetof(struct rptadv_echolink_descriptor_v1, account_set_prepared_jitter) ==
                   RPTADV_ECHOLINK_DESCRIPTOR_EGRESS_MIN_SIZE, "released egress prefix");
_Static_assert(sizeof(struct rptadv_echolink_descriptor_v1) ==
                   RPTADV_ECHOLINK_DESCRIPTOR_TIMING_MIN_SIZE, "complete managed suffix");

_Static_assert(sizeof(struct rptadv_echolink_egress_observer_v1) == 32,
               "complete native eligibility metadata observer");
_Static_assert(offsetof(struct rptadv_echolink_descriptor_v1, peer_retire_egress) ==
                   offsetof(struct rptadv_echolink_descriptor_v1, peer_observe) +
                       sizeof(((struct rptadv_echolink_descriptor_v1 *)0)->peer_observe),
               "actual retirement appends after the complete released prefix");

_Static_assert(offsetof(struct rptadv_echolink_account_config_v1, aprs_server) == 344,
               "APRS endpoint appends without moving existing account fields");
_Static_assert(sizeof(struct rptadv_echolink_account_config_v1) == 360,
               "complete account configuration extent");
_Static_assert(offsetof(struct rptadv_echolink_timed_account_config_v1, prefix) == 0,
               "timed configuration begins with the unchanged legacy prefix");
_Static_assert(offsetof(struct rptadv_echolink_timed_account_config_v1,
                        receive_silence_timeout_ms) == 360,
               "timed configuration appends a single duration");
_Static_assert(sizeof(struct rptadv_echolink_timed_account_config_v1) == 368,
               "timed configuration preserves native tail alignment");

_Static_assert(offsetof(struct rptadv_echolink_event_v1, taken) == 32,
               "incoming ownership acknowledgement layout");
_Static_assert(sizeof(struct rptadv_echolink_event_v1) == 40,
               "complete borrowed incoming event layout");
_Static_assert(sizeof(struct rptadv_echolink_account_observation_v1) == 280,
               "complete account metadata layout");
_Static_assert(sizeof(struct rptadv_echolink_peer_observation_v1) == 288,
               "complete serial peer metadata layout");
_Static_assert(offsetof(struct rptadv_echolink_peer_observation_v1, jitter) == 120,
               "source-clock jitter metadata layout");
_Static_assert(offsetof(struct rptadv_echolink_descriptor_v1, account_observe) ==
                   offsetof(struct rptadv_echolink_descriptor_v1, account_apply_prepared) +
                       sizeof(((struct rptadv_echolink_descriptor_v1 *)0)->account_apply_prepared),
               "observer tail preserves prepared account application");
_Static_assert(offsetof(struct rptadv_echolink_peer_info_v1, source) == 64,
               "observed incoming endpoint tail layout");
_Static_assert(sizeof(struct rptadv_echolink_peer_info_v1) == 80,
               "complete verified identity record layout");
_Static_assert(sizeof(struct rptadv_echolink_read_result_v1) == 28,
               "source-rate read result layout");
_Static_assert(offsetof(struct rptadv_echolink_read_result_v1, represented_node_number) == 24,
               "represented human sender identity tail layout");
_Static_assert(offsetof(struct rptadv_echolink_descriptor_v1, account_apply_prepared) ==
                   offsetof(struct rptadv_echolink_descriptor_v1, peer_send_text) +
                       sizeof(((struct rptadv_echolink_descriptor_v1 *)0)->peer_send_text),
               "prepared apply preserves the preceding text group");
_Static_assert(offsetof(struct rptadv_echolink_read_result_v1, finish_pending) == 16,
               "finite-completion request layout");
_Static_assert(offsetof(struct rptadv_echolink_descriptor_v1, peer_read) ==
                   offsetof(struct rptadv_echolink_descriptor_v1, peer_destroy) +
                       sizeof(((struct rptadv_echolink_descriptor_v1 *)0)->peer_destroy),
               "media tail preserves the network prefix");

int main(int argc, char **argv)
{
    const struct rptadv_echolink_descriptor_v1 *api = rptadv_echolink_descriptor_v1();
    assert(api != NULL);
    assert(api->struct_size == sizeof(*api));
    assert(api->abi_version == 1);
    assert(api->struct_size >= RPTADV_ECHOLINK_DESCRIPTOR_EGRESS_MIN_SIZE);
    assert(api->peer_retire_egress != NULL && api->peer_egress_observer != NULL);
    assert(memcmp(api->capability, "rptadv.echolink.v1", 19) == 0);
    struct rptadv_echolink_runtime_config_v1 config = {0};
    config.struct_size = sizeof(config);
    config.abi_version = 1;
    assert(argc == 1 || argc == 4);
    if (argc == 4) {
        config.worker_threads = 1;
        config.gsm_library = (struct rptadv_echolink_bytes_v1){
            (const uint8_t *)argv[1], strlen(argv[1])};
        config.speex_library = (struct rptadv_echolink_bytes_v1){
            (const uint8_t *)argv[2], strlen(argv[2])};
        config.jitter_library = (struct rptadv_echolink_bytes_v1){
            (const uint8_t *)argv[3], strlen(argv[3])};
    }
    struct rptadv_echolink_context *context = NULL;
    assert(api->context_create(&config, &context) == RPTADV_ECHOLINK_OK);
    struct rptadv_echolink_account_config_v1 account_config = {0};
    account_config.struct_size = sizeof(account_config);
    account_config.abi_version = 1;
    struct rptadv_echolink_account *account = NULL;
    assert(api->account_prepare(context, &account_config, NULL, &account) == RPTADV_ECHOLINK_OK);
    assert(account != NULL);
    struct rptadv_echolink_account *prepared = NULL;
    assert(api->account_prepare(context, &account_config, NULL, &prepared) == RPTADV_ECHOLINK_OK);
    assert(api->account_apply_prepared != NULL);
    assert(api->account_apply_prepared(account, prepared) == RPTADV_ECHOLINK_OK);
    assert(api->account_apply_prepared(account, prepared) == RPTADV_ECHOLINK_OK);

    /* Old readers ignore appended bytes and accept all complete legacy prefixes. */
    struct sized_account {
        struct rptadv_echolink_timed_account_config_v1 timed;
        uint64_t unrecognized_tail;
    } extended = {.unrecognized_tail = UINT64_C(0xabcddcbaff00ff00)};
    extended.timed.prefix.abi_version = 1;
    const uint32_t sizes[] = {360, 361, 367, 368, sizeof(extended)};
    for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++) {
        extended.timed.prefix.struct_size = sizes[i];
        struct rptadv_echolink_account *legacy = NULL;
        assert(api->account_prepare(context, &extended.timed.prefix, NULL, &legacy) ==
               RPTADV_ECHOLINK_OK);
        assert(legacy != NULL);
        assert(extended.unrecognized_tail == UINT64_C(0xabcddcbaff00ff00));
        api->account_destroy(legacy);
    }

    const struct rptadv_echolink_timing_descriptor_v1 *timing =
        rptadv_echolink_timing_descriptor_v1();
    assert(timing != NULL && timing->abi_version == 1);
    assert(timing->struct_size >= RPTADV_ECHOLINK_RECEIVE_TIMING_DESCRIPTOR_MIN_SIZE);
    assert(timing->account_prepare_timed != NULL);
    extended.timed.prefix.struct_size = sizeof(extended.timed);
    const uint32_t intervals[] = {500, 680, 0};
    for (size_t i = 0; i < sizeof(intervals) / sizeof(intervals[0]); i++) {
        extended.timed.receive_silence_timeout_ms = intervals[i];
        struct rptadv_echolink_account *timed = NULL;
        const rptadv_echolink_status status =
            timing->account_prepare_timed(context, &extended.timed, NULL, &timed);
        if (intervals[i] == 0) {
            assert(status == RPTADV_ECHOLINK_INVALID && timed == NULL);
        } else {
            assert(status == RPTADV_ECHOLINK_OK && timed != NULL);
            api->account_destroy(timed);
        }
    }
    extended.timed.prefix.struct_size = 367;
    extended.timed.receive_silence_timeout_ms = 500;
    struct rptadv_echolink_account *partial = NULL;
    assert(timing->account_prepare_timed(context, &extended.timed, NULL, &partial) ==
           RPTADV_ECHOLINK_INVALID && partial == NULL);
    api->context_destroy(context);
    assert(api->account_stop(account) == RPTADV_ECHOLINK_OK);
    api->account_destroy(account);
    api->account_destroy(prepared);
    api->account_destroy(NULL);
    return 0;
}
