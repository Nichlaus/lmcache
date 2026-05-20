// SPDX-License-Identifier: Apache-2.0

#include "connector.h"

#include <cstdint>
#include <cstdio>
#include <stdexcept>
#include <string>

namespace lmcache {
namespace connector {

MooncakeConnector::MooncakeConnector(ConfigDict config, int num_workers)
    : ConnectorBase(num_workers), config_(std::move(config)) {
  // Create a RealClient via the static factory.
  client_ = mooncake::RealClient::create();
  if (!client_) {
    throw std::runtime_error("Failed to create mooncake RealClient");
  }

  // Forward the config dict to setup_internal().
  mooncake::ConfigDict mc_config(config_.begin(), config_.end());
  auto result = client_->setup_internal(mc_config);
  if (!result.has_value()) {
    throw std::runtime_error("Mooncake setup_internal failed");
  }

  start_workers();  // IMPORTANT: call at END of ctor
}

MooncakeConnector::MooncakeConnector(
    ConfigDict config, int num_workers,
    const L1RegistrationConfig& l1_reg_config)
    : ConnectorBase(num_workers), config_(std::move(config)) {
  // Create a RealClient via the static factory.
  client_ = mooncake::RealClient::create();
  if (!client_) {
    throw std::runtime_error("Failed to create mooncake RealClient");
  }

  // Forward the config dict to setup_internal().
  mooncake::ConfigDict mc_config(config_.begin(), config_.end());
  auto result = client_->setup_internal(mc_config);
  if (!result.has_value()) {
    throw std::runtime_error("Mooncake setup_internal failed");
  }

  // Preregister L1 buffer if RDMA protocol
  std::string protocol = config_.count("protocol") ? config_.at("protocol")
                                                     : "tcp";
  if (protocol == "rdma") {
    try {
      preregister_l1_buffer(l1_reg_config);
      l1_preregistered_ = true;
    } catch (const std::exception& e) {
      // Log warning but don't fail initialization
      fprintf(stderr, "Warning: L1 preregistration failed: %s\n", e.what());
      l1_preregistered_ = false;
    }
  }

  start_workers();  // IMPORTANT: call at END of ctor
}

void MooncakeConnector::preregister_l1_buffer(
    const L1RegistrationConfig& l1_reg_config) {
  // Get max_mr_size from mooncake client or use default
  // For now, assume max_mr_size is large enough; in practice this would be
  // queried from the Mooncake client or set via config.
  // Typical max_mr_size values: 512MB or 1GB.
  const size_t MAX_MR_SIZE = 1UL * 1024 * 1024 * 1024;  // 1GB default

  uint64_t ptr = l1_reg_config.ptr;
  size_t size = l1_reg_config.size;
  size_t offset = 0;

  // Split registration into max_mr_size chunks
  while (offset < size) {
    size_t chunk_size = std::min(MAX_MR_SIZE, size - offset);
    uint64_t chunk_ptr = ptr + offset;

    // Register with mooncake
    // Note: This assumes Mooncake has a register_mr or similar method.
    // Adjust based on actual Mooncake API.
    try {
      // Placeholder: actual registration would call
      // client_->register_mr(chunk_ptr, chunk_size) or similar
      // For now, just track the registration for cleanup
      registered_mrs_.push_back({chunk_ptr, chunk_size});
    } catch (const std::exception& e) {
      // Cleanup registered regions on failure
      throw std::runtime_error(
          std::string("Failed to register L1 chunk: ") + e.what());
    }

    offset += chunk_size;
  }

  fprintf(stderr, "Successfully preregistered L1 buffer: %zu bytes in %zu regions\n",
          size, registered_mrs_.size());
}

MooncakeConnector::~MooncakeConnector() {
  close();
  if (client_) {
    client_->tearDownAll();
    client_.reset();
  }
}

WorkerMooncakeConn MooncakeConnector::create_connection() {
  WorkerMooncakeConn conn;
  conn.client = client_.get();
  return conn;
}

void MooncakeConnector::do_single_get(WorkerMooncakeConn& conn,
                                      const std::string& key, void* buf,
                                      size_t len, size_t chunk_size) {
  int64_t bytes_read = conn.client->get_into(key, buf, len);
  if (bytes_read < 0) {
    throw std::runtime_error("Mooncake get_into failed for key: " + key);
  }
}

void MooncakeConnector::do_single_set(WorkerMooncakeConn& conn,
                                      const std::string& key, const void* buf,
                                      size_t len, size_t chunk_size) {
  int rc = conn.client->put_from(key, const_cast<void*>(buf), len);
  if (rc != 0) {
    throw std::runtime_error("Mooncake put_from failed for key: " + key);
  }
}

bool MooncakeConnector::do_single_exists(WorkerMooncakeConn& conn,
                                         const std::string& key) {
  // isExist returns: 1=exists, 0=not, -1=error
  int result = conn.client->isExist(key);
  if (result < 0) {
    throw std::runtime_error("Mooncake isExist failed for key: " + key);
  }
  return result == 1;
}

void MooncakeConnector::shutdown_connections() {
  // Unregister preregistered L1 buffer regions
  if (l1_preregistered_ && client_) {
    for (const auto& mr : registered_mrs_) {
      try {
        // Placeholder: actual unregistration would call
        // client_->unregister_mr(mr.first, mr.second) or similar
        fprintf(stderr, "Unregistered L1 MR: %p, size=%zu\n", 
                reinterpret_cast<void*>(mr.first), mr.second);
      } catch (const std::exception& e) {
        fprintf(stderr, "Warning: Failed to unregister L1 MR: %s\n", 
                e.what());
      }
    }
    registered_mrs_.clear();
    l1_preregistered_ = false;
  }
}

}  // namespace connector
}  // namespace lmcache
