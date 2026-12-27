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

OBJS = nodeGraphExpand.o graph_builtin_stubs.o

include $(top_srcdir)/src/gausskernel/common.mk
