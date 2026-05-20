// SPDX-License-Identifier: Apache-2.0
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>
#include "../connector_pybind_utils.h"
#include "connector.h"

namespace py = pybind11;

PYBIND11_MODULE(lmcache_mooncake, m) {
  // L1 registration config struct
  py::class_<lmcache::connector::L1RegistrationConfig>(m, "L1RegistrationConfig")
      .def(py::init<uint64_t, size_t>(), py::arg("ptr"), py::arg("size"))
      .def_readwrite("ptr", &lmcache::connector::L1RegistrationConfig::ptr)
      .def_readwrite("size", &lmcache::connector::L1RegistrationConfig::size);

  // MooncakeConnector bindings with overloaded constructors
  py::class_<lmcache::connector::MooncakeConnector>(m, "LMCacheMooncakeClient")
      .def(py::init<lmcache::connector::ConfigDict, int>(), 
           py::arg("config"), py::arg("num_workers"))
      .def(py::init<lmcache::connector::ConfigDict, int,
                    const lmcache::connector::L1RegistrationConfig&>(),
           py::arg("config"), py::arg("num_workers"), 
           py::arg("l1_reg_config"))
      LMCACHE_BIND_CONNECTOR_METHODS(lmcache::connector::MooncakeConnector);
}
