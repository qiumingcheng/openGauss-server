#-------------------------------------------------------------------------
#
# Makefile for src/gausskernel/graph
#
#-------------------------------------------------------------------------

subdir = src/gausskernel/graph
top_builddir = ../../..
include $(top_builddir)/src/Makefile.global

ifneq "$(MAKECMDGOALS)" "clean"
  ifneq "$(MAKECMDGOALS)" "distclean"
    ifneq "$(shell which g++ |grep hutaf_llt |wc -l)" "1"
      -include $(DEPEND)
    endif
  endif
endif

OBJS = nodeGraphExpand.o \
       graph_builtin_stubs.o \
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
       graphstats_p3.o

include $(top_srcdir)/src/gausskernel/common.mk
