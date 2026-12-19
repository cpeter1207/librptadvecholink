.DEFAULT_GOAL := all

CARGO ?= cargo
CC ?= cc
READELF ?= readelf
PYTHON ?= python3
DOXYGEN ?= doxygen
CPPCHECK ?= cppcheck
CARGO_TARGET_DIR ?= target
PACKAGE := librptadvecholink
CRATE := rptadv_echolink
VERSION ?= $(shell dpkg-parsechangelog -S Version | sed 's/-[0-9]*$$//' | tr '~' '-')
PACKAGE_VERSION ?= $(VERSION)
SOVERSION := 1
PREFIX ?= /usr
LIBDIR ?= $(PREFIX)/lib
DESTDIR ?=
LIBRARY_BASENAME := lib$(CRATE)
TARGET_LIBRARY := $(CARGO_TARGET_DIR)/release/$(LIBRARY_BASENAME).so
LIBRARY_VERSIONED := build/$(LIBRARY_BASENAME).so.$(SOVERSION).$(PACKAGE_VERSION)
LIBRARY_SONAME := build/$(LIBRARY_BASENAME).so.$(SOVERSION)
LIBRARY_LINK := build/$(LIBRARY_BASENAME).so
HEADER := include/rptadv_echolink.h
RUST_SOURCES := $(shell find src tests -name '*.rs' -type f)
PC_TEMPLATE := rptadv_echolink.pc.in
PC_FILE := build/rptadv_echolink.pc
SMOKE_SOURCE := tests/test_abi.c
SMOKE_BINARY := build/abi-header-smoke
DEBIAN_VERSION = $(shell dpkg-parsechangelog -S Version)
DEBIAN_ARCH = $(shell dpkg-architecture -qDEB_HOST_ARCH)
DEBIAN_MULTIARCH = $(shell dpkg-architecture -qDEB_HOST_MULTIARCH)
DEBIAN_RUNTIME_DEB := build/librptadvecholink1_$(DEBIAN_VERSION)_$(DEBIAN_ARCH).deb
DEBIAN_DEV_DEB := build/librptadvecholink-dev_$(DEBIAN_VERSION)_$(DEBIAN_ARCH).deb
STAGE := build/stage
COVERAGE_TOOLCHAIN ?= nightly-2025-02-20
COVERAGE_REPORT := build/coverage/rust.json
export ECHO_RUST_REPORT

SONAME_RUSTFLAGS = $(RUSTFLAGS) -C link-arg=-Wl,-soname,$(LIBRARY_BASENAME).so.$(SOVERSION)

.PHONY: all quality lint static-analysis docs rustdoc test coverage coverage-generate platform-verify install install-check package-check debian-package-check release-packages dist clean FORCE

all: $(LIBRARY_VERSIONED) $(LIBRARY_SONAME) $(LIBRARY_LINK)

build:
	mkdir -p $@

$(TARGET_LIBRARY): Cargo.toml Cargo.lock build.rs $(HEADER) $(RUST_SOURCES)
	RUSTFLAGS="$(SONAME_RUSTFLAGS)" CARGO_TARGET_DIR=$(CARGO_TARGET_DIR) $(CARGO) build --release --locked

$(LIBRARY_VERSIONED): $(TARGET_LIBRARY) | build
	cp $(TARGET_LIBRARY) $@
	$(READELF) -d $@ | grep -F '$(LIBRARY_BASENAME).so.$(SOVERSION)'
	! $(READELF) -d $@ | grep -E 'libasterisk|res_usbradio|libasound|libportaudio'

$(LIBRARY_SONAME): $(LIBRARY_VERSIONED)
	ln -sf $(notdir $<) $@

$(LIBRARY_LINK): $(LIBRARY_SONAME)
	ln -sf $(notdir $<) $@

$(PC_FILE): $(PC_TEMPLATE) FORCE | build
	sed -e 's|@PREFIX@|$(PREFIX)|' -e 's|@LIBDIR@|$(LIBDIR)|' \
		-e 's|@VERSION@|$(PACKAGE_VERSION)|' -e 's|@ABI_VERSION@|$(SOVERSION)|' $< > $@

test: all
	$(PYTHON) tests/test_debian_manifest.py
	set -eu; if test -z "$(ECHO_RUST_REPORT)"; then \
		$(CARGO) test --all-targets --locked; \
	else \
		$(PYTHON) tests/coverage_stamp.py verify "$(COVERAGE_TOOLCHAIN)" "$(ECHO_RUST_REPORT)" "$(RPTADV_CODEC_DIR)"; \
		$(PYTHON) tests/check_coverage.py "$(ECHO_RUST_REPORT)"; \
	fi
	$(MAKE) $(SMOKE_BINARY)
	LD_LIBRARY_PATH="$(CURDIR)/build:$$LD_LIBRARY_PATH" ./$(SMOKE_BINARY)

# Use released Debian native providers for both execution and evidence.
test coverage coverage-generate: export RPTADV_CODEC_DIR := /usr/lib/$(DEBIAN_MULTIARCH)

coverage-generate:
	mkdir -p build/coverage
	rm -f $(COVERAGE_REPORT) build/coverage/native-evidence.json
	set -eu; inputs=$$($(PYTHON) tests/coverage_stamp.py inputs "$(COVERAGE_TOOLCHAIN)" "$(COVERAGE_REPORT)" "$(RPTADV_CODEC_DIR)"); \
		$(CARGO) +$(COVERAGE_TOOLCHAIN) llvm-cov --locked --all-targets --branch --json \
			--output-path "$(COVERAGE_REPORT)"; \
		$(PYTHON) tests/check_coverage.py "$(COVERAGE_REPORT)"; \
		$(PYTHON) tests/coverage_stamp.py record "$(COVERAGE_TOOLCHAIN)" "$(COVERAGE_REPORT)" "$(RPTADV_CODEC_DIR)" "$$inputs"

coverage:
	$(PYTHON) tests/coverage_stamp.py verify "$(COVERAGE_TOOLCHAIN)" "$(COVERAGE_REPORT)" "$(RPTADV_CODEC_DIR)"
	$(PYTHON) tests/check_coverage.py "$(COVERAGE_REPORT)"

# AMD64's instrumented suite is its sole Rust test run. Debian still runs
# manifest/C checks, then staged and extracted-package ABI checks; ARM runs
# the normal uninstrumented Rust suite via Debian packaging.
platform-verify: export DEB_BUILD_OPTIONS := $(filter-out nocheck,$(DEB_BUILD_OPTIONS))
ifeq ($(DEBIAN_ARCH),amd64)
platform-verify: coverage-generate
	$(MAKE) ECHO_RUST_REPORT="$(abspath $(COVERAGE_REPORT))" package-check
else
platform-verify: package-check
endif

quality: lint static-analysis docs

lint:
	$(CARGO) fmt --all -- --check
	ruff format --check tests
	ruff check tests

static-analysis:
	$(CARGO) clippy --all-targets -- -D warnings
	$(CPPCHECK) --force --check-level=exhaustive --enable=warning,style,performance,portability --error-exitcode=1 \
		--std=c11 -Iinclude $(wildcard tests/*.c)

docs: rustdoc | build
	$(DOXYGEN) Doxyfile || { cat build/doxygen-warnings.log; exit 1; }
	test ! -s build/doxygen-warnings.log

rustdoc:
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --no-deps --locked

$(SMOKE_BINARY): $(SMOKE_SOURCE) $(HEADER) $(LIBRARY_LINK) | build
	$(CC) -std=c11 -Wall -Wextra -Werror -Iinclude $< -Lbuild \
		-l$(CRATE) -Wl,-rpath,'$$ORIGIN' -o $@

install: all $(PC_FILE)
	install -d $(DESTDIR)$(LIBDIR) $(DESTDIR)$(PREFIX)/include/rptadv_echolink \
		$(DESTDIR)$(LIBDIR)/pkgconfig
	install -m 0755 $(LIBRARY_VERSIONED) $(DESTDIR)$(LIBDIR)/
	ln -sf $(notdir $(LIBRARY_VERSIONED)) $(DESTDIR)$(LIBDIR)/$(notdir $(LIBRARY_SONAME))
	ln -sf $(notdir $(LIBRARY_SONAME)) $(DESTDIR)$(LIBDIR)/$(notdir $(LIBRARY_LINK))
	install -m 0644 $(HEADER) $(DESTDIR)$(PREFIX)/include/rptadv_echolink/
	install -m 0644 $(PC_FILE) $(DESTDIR)$(LIBDIR)/pkgconfig/

install-check: all
	rm -rf $(STAGE)
	$(MAKE) DESTDIR=$(CURDIR)/$(STAGE) PREFIX=/usr LIBDIR=/usr/lib/$(DEBIAN_MULTIARCH) install
	test -f $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED))
	test -L $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_SONAME))
	test -L $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_LINK))
	test -f $(STAGE)/usr/include/rptadv_echolink/$(notdir $(HEADER))
	test ! -e $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(LIBRARY_BASENAME).a
	$(READELF) -d $(STAGE)/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED)) | grep -F '$(LIBRARY_BASENAME).so.$(SOVERSION)'
	$(CC) -std=c11 -Wall -Wextra -Werror -I$(STAGE)/usr/include/rptadv_echolink $(SMOKE_SOURCE) \
		-L$(STAGE)/usr/lib/$(DEBIAN_MULTIARCH) -l$(CRATE) \
		-Wl,-rpath,$(CURDIR)/$(STAGE)/usr/lib/$(DEBIAN_MULTIARCH) -o $(STAGE)/abi-header-smoke
	$(STAGE)/abi-header-smoke

package-check:
	rm -rf build/package-source
	mkdir -p build/package-source
	tar --exclude='./.git' --exclude='./.work' --exclude='./.work-target' --exclude='./build' --exclude='./target' --exclude='./.superpowers' --exclude='./.quality-tools' -cf - . | \
		tar -xf - -C build/package-source
	chmod 0755 build/package-source/debian/rules
	cd build/package-source && dpkg-buildpackage -us -uc -b
	$(MAKE) -C build/package-source install-check
	test -f $(DEBIAN_RUNTIME_DEB)
	test -f $(DEBIAN_DEV_DEB)
	rm -rf build/package-stage
	mkdir -p build/package-stage
	dpkg-deb --extract $(DEBIAN_RUNTIME_DEB) build/package-stage
	dpkg-deb --extract $(DEBIAN_DEV_DEB) build/package-stage
	test -f build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED))
	test -L build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_SONAME))
	test -L build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_LINK))
	test -f build/package-stage/usr/include/rptadv_echolink/$(notdir $(HEADER))
	$(READELF) -d build/package-stage/usr/lib/$(DEBIAN_MULTIARCH)/$(notdir $(LIBRARY_VERSIONED)) | grep -F '$(LIBRARY_BASENAME).so.$(SOVERSION)'
	$(CC) -std=c11 -Wall -Wextra -Werror -Ibuild/package-stage/usr/include/rptadv_echolink $(SMOKE_SOURCE) \
		-Lbuild/package-stage/usr/lib/$(DEBIAN_MULTIARCH) -l$(CRATE) \
		-Wl,-rpath,$(CURDIR)/build/package-stage/usr/lib/$(DEBIAN_MULTIARCH) -o build/package-stage/abi-header-smoke
	build/package-stage/abi-header-smoke
	rm -rf build/package-source

debian-package-check: package-check

release-packages: package-check dist
	rm -rf build/debian-source
	mkdir -p build/debian-source
	cp $(DEBIAN_RUNTIME_DEB) $(DEBIAN_DEV_DEB) build/debian-source/

dist:
	mkdir -p build
	git -c safe.directory=$(CURDIR) archive --format=tar --prefix=$(PACKAGE)-$(VERSION)/ HEAD | gzip -n > build/$(PACKAGE)-$(VERSION).tar.gz

clean:
	rm -rf build target

FORCE:
