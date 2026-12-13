/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Black-box CONNECT tunnel tests against `roxygen_client` and `roxygen_server`.

mod async_transport;
mod classic_proxy;
mod connect_stream;
mod connect_transport;
mod response_head;
mod stream_abort;
mod stream_oracles;
