const sorted = (rows) =>
  rows.sort((a, b) => {
    if (a.id === b.id) {
      return 0;
    }
    if (a.id < b.id) {
      return -1;
    }
    return 1;
  });

export { sorted };
