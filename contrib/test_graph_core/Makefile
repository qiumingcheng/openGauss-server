# contrib/test_graph_core/Makefile

MODULE_big = test_graph_core
OBJS = test_graph_core.o test_graph_btree.o test_graph_batch.o \
	test_graph_batch_mapping.o test_graph_cost.o test_graph_plan.o \
	test_graph_provenance.o test_graph_fixed.o

EXTENSION = test_graph_core
DATA = test_graph_core--1.0.sql

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/test_graph_core
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
override CPPFLAGS := $(filter-out -fPIE,$(CPPFLAGS)) -fPIC
override CFLAGS := $(filter-out -fPIE,$(CFLAGS)) -fPIC
override CXXFLAGS := $(filter-out -fPIE,$(CFLAGS)) -fPIC
endif
