// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "../connector_base.h"
#include "real_client.h"

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace lmcache {
namespace connector {

// ConfigDict mirrors mooncake::ConfigDict
// (std::unordered_map<std::string, std::string>).
using ConfigDict = std::unordered_map<std::string, std::string>;

// Per-worker connection state for the Mooncake connector.
// Each worker holds a raw pointer to the shared
// RealClient (owned by MooncakeConnector).
struct WorkerMooncakeConn {
  mooncake::RealClient* client{nullptr};
};

// L1 memory registration configuration for RDMA preregistration.
struct L1RegistrationConfig {
  uint64_t ptr;      // L1 memory base pointer
  size_t size;       // Total L1 memory size
};

class MooncakeConnector : public ConnectorBase<WorkerMooncakeConn> {
 public:
  MooncakeConnector(ConfigDict config, int num_workers);
  MooncakeConnector(ConfigDict config, int num_workers,
                    const L1RegistrationConfig& l1_reg_config);
  ~MooncakeConnector() override;

 protected:
  WorkerMooncakeConn create_connection() override;

  void do_single_get(WorkerMooncakeConn& conn, const std::string& key,
                     void* buf, size_t len, size_t chunk_size) override;

  void do_single_set(WorkerMooncakeConn& conn, const std::string& key,
                     const void* buf, size_t len, size_t chunk_size) override;

  bool do_single_exists(WorkerMooncakeConn& conn,
                        const std::string& key) override;

  void shutdown_connections() override;

 private:
  // Preregister L1 buffer in RDMA mode by splitting into max_mr_size chunks.
  void preregister_l1_buffer(const L1RegistrationConfig& l1_reg_config);

  // Shared Mooncake RealClient instance.
  std::shared_ptr<mooncake::RealClient> client_;

  // The original config dict (kept for diagnostics).
  ConfigDict config_;

  // Registered memory regions for preregistration (for cleanup).
  std::vector<std::pair<uint64_t, size_t>> registered_mrs_;

  // Flag indicating if L1 preregistration is active.
  bool l1_preregistered_{false};
};

}  // namespace connector
}  // namespace lmcache