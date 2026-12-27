#-------------------------------------------------------------------------
#
# Makefile for src/gausskernel/graph
#
#-------------------------------------------------------------------------

subdir = src/gausskernel/graph
top_builddir = ../../..
include $(top_builddir)/src/Makefile.global
override CXXFLAGS += -O3 -fexpensive-optimizations -faggressive-loop-optimizations

ifneq "$(MAKECMDGOALS)" "clean"
  ifneq "$(MAKECMDGOALS)" "distclean"
    ifneq "$(shell which g++ |grep hutaf_llt |wc -l)" "1"
      -include $(DEPEND)
    endif
  endif
endif

OBJS = nodeGraphExpand.o \
       graph_provider.o \
       graph_btree_provider.o \
       graph_batch.o \
       graph_fixed.o \
       graph_meet.o \
       graphidp.o \
       costgraph.o \
       graphpath.o \
       graph_pgq_plan.o \
       graph_pgq.o \
       graphstats.o \
       graph_stats_feedback.o \
       graph_stats_store.o \
       graph_stats_collect.o \
       graph_stats_path_collect.o \
       graph_traverse.o \
       graph_bidirectional.o \
       graph_weighted.o \
       graph_traverse_store.o \
       graph_path_cost.o \
       graph_paths.o

include $(top_srcdir)/src/gausskernel/common.mk
